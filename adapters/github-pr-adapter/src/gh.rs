//! The `gh` seam: shell out to the GitHub CLI and parse its JSON into an
//! [`Observation`].
//!
//! # Why a subprocess (and why injectable)
//!
//! The adapter reaches GitHub through the user's already-authenticated `gh` CLI
//! rather than reimplementing GitHub auth/HTTP — parity with the old
//! `agent-ipc-github` skill, and it inherits the user's token, enterprise host,
//! and proxy config for free. The binary is overridable via [`ENV_GH_BIN`] so
//! tests point at a FAKE `gh` that emits recorded JSON — the whole poll→diff→
//! publish loop then runs with no network or auth (card-10 decision 2).
//!
//! # Calls per poll
//!
//! - `gh pr view` for mergeability, the whole-PR CI rollup and the head commit.
//! - `gh api …/pulls/N/reviews`, `…/issues/N/comments`, `…/pulls/N/comments` for
//!   the three review-ish signals. These REST endpoints return **integer ids**, so
//!   the diff can use a monotonic highest-id cursor (review item B) instead of a
//!   non-monotone count.
//!
//! # Conditional list requests (ADR-0035)
//!
//! The three lists are fetched with `If-None-Match` and the `ETag` of the last
//! body, so an unchanged list comes back `304 Not Modified`, which GitHub does not
//! bill against the 5,000/hr core limit
//! (<https://docs.github.com/en/rest/using-the-rest-api/best-practices-for-using-the-rest-api#use-conditional-requests-if-appropriate>).
//! Without it, every poll of every list was billed. The tags live in this
//! process's memory only, so a restart costs one billed call per list; persisting
//! them would need a protocol and storage change for what is only a cache.
//!
//! # Strict, fail-CLOSED parsing (review item A)
//!
//! A structurally-valid-but-incomplete gh response (a missing/null `mergeable`,
//! `statusCheckRollup`, or a non-array list) is NOT treated as an empty state —
//! that would fire spurious edges and rewrite the baseline to zeros, causing a
//! full false re-fire storm on the next healthy poll. Instead such a response is a
//! [`GhError::Parse`], which the run loop treats as TRANSIENT (skip the poll, keep
//! the baseline, retry) — distinct from a present-but-empty `[]`, which is a real
//! "nothing here yet".
//!
//! # Error classification (the failure modes design/01 calls out)
//!
//! A non-zero `gh` is classified from its stderr into a [`GhError`] the run loop
//! reacts to differently: [`GhError::AuthMissing`] is fatal (exit non-zero so the
//! supervisor records + surfaces it — no silent spin), [`GhError::RateLimited`]
//! triggers an in-adapter backoff-and-retry (bounded — review item G), and
//! anything else is a fatal [`GhError::Failed`].

use std::sync::Mutex;

use serde_json::Value;
use tracing::debug;

use crate::snapshot::{
    CiRollup, CommitSha, FailedCheck, MergeableObserved, Observation, PrStateObserved,
};

/// Env var overriding the `gh` binary (card-10 decision 2: injectable for tests).
pub const ENV_GH_BIN: &str = "MAILBOX_GH_BIN";

/// Default binary: the real `gh` on `PATH`.
const DEFAULT_GH_BIN: &str = "gh";

/// A failure invoking or parsing `gh`. Business errors are values, never panics
/// (type-driven design). The variant drives how the run loop reacts.
#[derive(Debug, thiserror::Error)]
pub enum GhError {
    /// `gh` is not authenticated (or the token expired). Fatal: the adapter exits
    /// non-zero so the supervisor records + surfaces it via its give-up path
    /// (design/01 failure mode: "gh auth missing → exit non-zero").
    #[error("gh authentication is missing or expired: {0}")]
    AuthMissing(String),
    /// `gh` hit a GitHub rate limit. Not immediately fatal: the run loop backs off
    /// and retries inside the adapter (design/01), up to a bounded budget.
    #[error("gh reported a GitHub rate limit: {0}")]
    RateLimited(String),
    /// `gh` failed for some other reason (bad repo, network, unexpected output).
    /// Fatal, so a genuinely broken watch surfaces rather than spinning.
    #[error("gh command failed: {0}")]
    Failed(String),
    /// The `gh` binary could not be spawned at all (not on PATH / bad override).
    #[error("could not run gh binary {bin:?}: {source}")]
    Spawn {
        bin: String,
        #[source]
        source: std::io::Error,
    },
    /// `gh` exited 0 but its JSON was malformed or structurally incomplete (a
    /// missing/null required field). TRANSIENT — the run loop skips the poll and
    /// keeps the baseline (never fail-open to zeros — review item A).
    #[error("gh returned an unexpected/incomplete response: {0}")]
    Parse(String),
    /// A review-request search reported more pending requests than GitHub search
    /// will return (1,000), so the set cannot be seen whole and entries cannot be
    /// told from churn. Fatal, so the watch shows `failed` (ADR-0030).
    #[error(
        "{total_count} open review requests; GitHub search returns at most 1,000, so the set cannot be watched"
    )]
    SearchTruncated { total_count: u64 },
    /// The review-request set changed between the pages of one poll, so the pages
    /// do not describe one set. TRANSIENT: skip the poll and keep the baseline.
    #[error(
        "the review-request set changed while paging: {seen} PRs seen, search reported {total_count}"
    )]
    SetChangedWhilePaging { seen: u64, total_count: u64 },
}

/// The `gh` binary, shared by both of the adapter's modes.
pub struct Gh {
    bin: String,
}

impl Gh {
    /// Resolve the `gh` binary from [`ENV_GH_BIN`], else the real `gh` on PATH.
    pub fn from_env() -> Self {
        let bin = std::env::var(ENV_GH_BIN)
            .ok()
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| DEFAULT_GH_BIN.to_string());
        Self { bin }
    }

    /// Run `gh` with `args`, returning its stdout or a classified [`GhError`].
    pub async fn run(&self, args: &[String]) -> Result<String, GhError> {
        let output = tokio::process::Command::new(&self.bin)
            .args(args)
            .output()
            .await
            .map_err(|source| GhError::Spawn {
                bin: self.bin.clone(),
                source,
            })?;

        if output.status.success() {
            return String::from_utf8(output.stdout)
                .map_err(|err| GhError::Parse(format!("gh stdout was not UTF-8: {err}")));
        }

        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        Err(classify_failure(&stderr))
    }

    /// A full GET of a REST list. No tag is sent, so a 304 cannot be the answer
    /// and is treated as a response we cannot account for.
    async fn get_fresh(&self, path: &str) -> Result<Fresh, GhError> {
        match interpret_get(path, &self.get_included(path, None).await?)? {
            Conditional::Fresh(fresh) => Ok(fresh),
            Conditional::NotModified => Err(GhError::Parse(format!(
                "{path} answered 304 to a request that sent no ETag"
            ))),
        }
    }

    /// A GET of a REST list that GitHub answers with 304 if `etag` is still
    /// current.
    async fn get_if_none_match(&self, path: &str, etag: &ETag) -> Result<Conditional, GhError> {
        interpret_get(path, &self.get_included(path, Some(etag)).await?)
    }

    /// Run `gh api <path> --include`, plus `If-None-Match` when given a tag, and
    /// hand back what it printed whatever its exit code: `gh` exits 1 on a 304, so
    /// [`interpret_get`] decides from the status line, not here.
    async fn get_included(
        &self,
        path: &str,
        if_none_match: Option<&ETag>,
    ) -> Result<GetOutput, GhError> {
        // The path stays the first argument after `api`, where the test fake
        // dispatches on it.
        let mut args = vec!["api".to_string(), path.to_string(), "--include".to_string()];
        if let Some(etag) = if_none_match {
            args.push("--header".to_string());
            args.push(format!("If-None-Match: {}", etag.0));
        }
        let output = tokio::process::Command::new(&self.bin)
            .args(&args)
            .output()
            .await
            .map_err(|source| GhError::Spawn {
                bin: self.bin.clone(),
                source,
            })?;
        Ok(GetOutput {
            success: output.status.success(),
            stdout: String::from_utf8(output.stdout)
                .map_err(|err| GhError::Parse(format!("gh stdout was not UTF-8: {err}")))?,
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        })
    }
}

/// What one `gh api --include` invocation printed, and whether it exited 0.
#[derive(Debug)]
struct GetOutput {
    success: bool,
    stdout: String,
    stderr: String,
}

/// Decide what a `gh api --include` GET returned.
///
/// A 304 status line wins over the exit code, because `gh` exits 1 on one
/// ("gh: HTTP 304"). Any other non-zero exit is classified from stderr exactly as
/// [`Gh::run`] does, so a rate limit still backs off and a missing login is still
/// fatal. A zero exit must carry a 2xx status line; anything else is a transient
/// parse error, so the poll is skipped and the baseline kept.
fn interpret_get(path: &str, out: &GetOutput) -> Result<Conditional, GhError> {
    let response = parse_included(&out.stdout);
    if matches!(&response, Some(response) if response.status == 304) {
        return Ok(Conditional::NotModified);
    }
    if !out.success {
        return Err(classify_failure(&out.stderr));
    }
    match response {
        Some(response) if (200..300).contains(&response.status) => Ok(Conditional::Fresh(Fresh {
            etag: response.etag,
            body: response.body.to_string(),
        })),
        Some(response) => Err(GhError::Parse(format!(
            "{path} exited 0 with HTTP {}",
            response.status
        ))),
        None => Err(GhError::Parse(format!(
            "{path} printed no HTTP status line despite --include"
        ))),
    }
}

/// An entity tag GitHub sent for a list body. Opaque: it is sent back verbatim,
/// weak (`W/"…"`) or strong.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ETag(String);

/// A full list body, billed, with the tag to send next time if GitHub gave one.
#[derive(Debug, PartialEq, Eq)]
struct Fresh {
    etag: Option<ETag>,
    body: String,
}

/// What a conditional GET returned.
#[derive(Debug, PartialEq, Eq)]
enum Conditional {
    /// The list is unchanged since the `ETag` that was sent. Not billed.
    NotModified,
    Fresh(Fresh),
}

/// The three REST lists a PR poll reads, each a monotonic highest-id cursor.
#[derive(Debug, Clone, Copy)]
enum PrList {
    Reviews,
    IssueComments,
    ReviewComments,
}

impl PrList {
    /// `pulls/N/comments` is labelled "review threads" because that is the name
    /// the `NewReviewThreads` edge and its log lines already use.
    fn label(self) -> &'static str {
        match self {
            PrList::Reviews => "reviews",
            PrList::IssueComments => "comments",
            PrList::ReviewComments => "review threads",
        }
    }

    fn path(self, owner: &str, repo: &str, number: u64) -> String {
        match self {
            PrList::Reviews => format!("repos/{owner}/{repo}/pulls/{number}/reviews"),
            PrList::IssueComments => format!("repos/{owner}/{repo}/issues/{number}/comments"),
            PrList::ReviewComments => format!("repos/{owner}/{repo}/pulls/{number}/comments"),
        }
    }
}

/// The last body seen for one list, reduced to what the diff needs. The max id
/// is stored rather than the body because a 304 means "the body you hold is
/// current", and the max id is all this adapter ever reads from it.
#[derive(Debug, Clone)]
struct CachedList {
    etag: ETag,
    max_id: u64,
}

/// One cache slot per [`PrList`], chosen by an exhaustive match so a new list
/// cannot compile without a slot of its own.
#[derive(Debug, Default)]
struct ListCache {
    reviews: Option<CachedList>,
    issue_comments: Option<CachedList>,
    review_comments: Option<CachedList>,
}

impl ListCache {
    fn slot(&mut self, list: PrList) -> &mut Option<CachedList> {
        match list {
            PrList::Reviews => &mut self.reviews,
            PrList::IssueComments => &mut self.issue_comments,
            PrList::ReviewComments => &mut self.review_comments,
        }
    }
}

/// A poll client bound to one PR, shelling out to `gh` under the given identity.
pub struct GhClient {
    gh: Gh,
    owner: String,
    repo: String,
    number: u64,
    /// A `Mutex` only so `observe` can take `&self`; it is never held across an
    /// `.await`.
    lists: Mutex<ListCache>,
}

impl GhClient {
    /// Build a client for `owner/repo#number`.
    pub fn new(gh: Gh, owner: impl Into<String>, repo: impl Into<String>, number: u64) -> Self {
        Self {
            gh,
            owner: owner.into(),
            repo: repo.into(),
            number,
            lists: Mutex::new(ListCache::default()),
        }
    }

    pub fn number(&self) -> u64 {
        self.number
    }

    /// `owner/repo`, the slug `gh --repo` wants.
    pub fn slug(&self) -> String {
        format!("{}/{}", self.owner, self.repo)
    }

    async fn run(&self, args: &[String]) -> Result<String, GhError> {
        self.gh.run(args).await
    }

    /// Poll GitHub once and build an [`Observation`]. Four `gh` calls (pr view +
    /// three conditional REST lists, each billed only when its list changed). A
    /// rate limit or parse failure on *any* call surfaces so the caller backs
    /// off/skips the whole poll.
    pub async fn observe(&self) -> Result<Observation, GhError> {
        let view = self
            .run(&[
                "pr".to_string(),
                "view".to_string(),
                self.number.to_string(),
                "--repo".to_string(),
                self.slug(),
                "--json".to_string(),
                // `url` rides along on a call we already make: it costs nothing and
                // it is the only correct way to link to a PR on a host that may not
                // be github.com. So does `headRefOid`, which is how a push is seen
                // without a request of its own (ADR-0036).
                "state,mergeable,statusCheckRollup,url,headRefOid".to_string(),
            ])
            .await?;
        let pr = parse_pr_view(&view)?;

        let max_review_id = self.max_id(PrList::Reviews).await?;
        let max_comment_id = self.max_id(PrList::IssueComments).await?;
        let max_review_thread_id = self.max_id(PrList::ReviewComments).await?;

        Ok(Observation {
            state: pr.state,
            mergeable: pr.mergeable,
            max_review_id,
            max_review_thread_id,
            max_comment_id,
            ci: pr.ci,
            failed_checks: pr.failed_checks,
            head: pr.head,
            pr_url: pr.url,
        })
    }

    /// Fetch one REST list, conditionally once there is a tag for it, and return
    /// the highest integer `id` in it (0 for a real empty list).
    ///
    /// The cache is written only after a body parses, so a malformed response
    /// can never become the thing later 304s vouch for.
    async fn max_id(&self, list: PrList) -> Result<u64, GhError> {
        let path = list.path(&self.owner, &self.repo, self.number);
        let cached = self.lock_lists().slot(list).clone();
        let previous_max_id = cached.as_ref().map(|cached| cached.max_id);
        let fresh = match cached {
            Some(cached) => match self.gh.get_if_none_match(&path, &cached.etag).await? {
                Conditional::NotModified => {
                    debug!(
                        list = list.label(),
                        max_id = cached.max_id,
                        "list unchanged (304, not billed)"
                    );
                    return Ok(cached.max_id);
                }
                Conditional::Fresh(fresh) => fresh,
            },
            None => self.gh.get_fresh(&path).await?,
        };
        let max_id = parse_max_id(list.label(), &fresh.body)?;
        // A `previous_max_id` means a tag was sent and the list had changed; none
        // means a first fetch, or a list GitHub sent no tag for last time.
        debug!(
            list = list.label(),
            max_id,
            previous_max_id,
            got_etag = fresh.etag.is_some(),
            "list fetched (billed)"
        );
        *self.lock_lists().slot(list) = fresh.etag.map(|etag| CachedList { etag, max_id });
        Ok(max_id)
    }

    /// A poisoned lock only means a panic elsewhere mid-update; the worst a stale
    /// entry can do is cost one billed call, so carry on with what is there.
    fn lock_lists(&self) -> std::sync::MutexGuard<'_, ListCache> {
        self.lists
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// A `gh api --include` response split into the parts this adapter reads.
#[derive(Debug, PartialEq, Eq)]
struct Included<'a> {
    status: u16,
    etag: Option<ETag>,
    body: &'a str,
}

/// Split `gh api --include` output into status, `ETag` and body, or `None` if it
/// does not start with an HTTP status line. `gh` ends the status line with `\n`
/// and each header with `\r\n` (measured with gh 2.105.0 against api.github.com), so
/// both endings are accepted throughout.
fn parse_included(stdout: &str) -> Option<Included<'_>> {
    let (status_line, mut rest) = stdout.split_once('\n')?;
    let mut parts = status_line.trim_end_matches('\r').split(' ');
    if !parts.next()?.starts_with("HTTP/") {
        return None;
    }
    let status = parts.next()?.parse().ok()?;

    let mut etag = None;
    loop {
        let (line, after) = rest.split_once('\n').unwrap_or((rest, ""));
        rest = after;
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.trim().eq_ignore_ascii_case("etag")
        {
            let value = value.trim();
            if !value.is_empty() {
                etag = Some(ETag(value.to_string()));
            }
        }
        if rest.is_empty() {
            break;
        }
    }
    Some(Included {
        status,
        etag,
        body: rest,
    })
}

/// Classify a failed `gh` invocation from its stderr. Rate-limit is checked first
/// (a rate-limited auth-looking message should still back off, not exit).
fn classify_failure(stderr: &str) -> GhError {
    let lower = stderr.to_ascii_lowercase();
    let detail = first_line(stderr);
    if lower.contains("rate limit") {
        GhError::RateLimited(detail)
    } else if lower.contains("gh auth login")
        || lower.contains("authentication")
        || lower.contains("not logged in")
        || lower.contains("to get started with github cli")
    {
        GhError::AuthMissing(detail)
    } else {
        GhError::Failed(detail)
    }
}

/// The first non-empty line of `text`, trimmed — a short detail for logs/errors
/// that never dumps a multi-line gh error.
fn first_line(text: &str) -> String {
    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("")
        .to_string()
}

/// The signals one `gh pr view` call yields. Named (not a positional tuple) so
/// `observe` reads each field at the boundary where it is produced.
#[derive(Debug)]
struct PrView {
    state: PrStateObserved,
    mergeable: MergeableObserved,
    ci: CiRollup,
    failed_checks: Vec<FailedCheck>,
    head: CommitSha,
    /// GitHub's own URL for this PR, when it reported one.
    url: Option<String>,
}

/// Parse the `gh pr view` payload into lifecycle state, mergeability, the CI
/// rollup, the failed-check names and the head commit. Fail-CLOSED (review item
/// A): a missing/null `state`, `mergeable`, `statusCheckRollup` or `headRefOid`
/// is a [`GhError::Parse`], not a silent default.
fn parse_pr_view(view: &str) -> Result<PrView, GhError> {
    let view: Value = serde_json::from_str(view)
        .map_err(|err| GhError::Parse(format!("pr view was not JSON: {err}")))?;

    // A present, non-null string is required; missing/null is an unexpected shape.
    let state = match required(&view, "state")? {
        Value::String(s) => parse_state(s),
        other => {
            return Err(GhError::Parse(format!(
                "pr view `state` was not a string: {other}"
            )));
        }
    };

    let mergeable = match required(&view, "mergeable")? {
        Value::String(s) => parse_mergeable(s),
        other => {
            return Err(GhError::Parse(format!(
                "pr view `mergeable` was not a string: {other}"
            )));
        }
    };

    let rollup = required(&view, "statusCheckRollup")?;
    let checks = rollup.as_array().ok_or_else(|| {
        GhError::Parse("pr view `statusCheckRollup` was not an array".to_string())
    })?;
    let (ci, failed_checks) = reduce_ci(checks);

    let head = match required(&view, "headRefOid")? {
        Value::String(s) => CommitSha::parse(s)
            .map_err(|err| GhError::Parse(format!("pr view `headRefOid`: {err}")))?,
        other => {
            return Err(GhError::Parse(format!(
                "pr view `headRefOid` was not a string: {other}"
            )));
        }
    };

    // NOT `required`: the URL only makes an event more legible, so a response
    // without one is a subject with no link — never a skipped poll, and never a
    // suppressed edge (review item A is about signals that DRIVE edges).
    let url = view
        .get("url")
        .and_then(Value::as_str)
        .map(str::to_string)
        .filter(|url| !url.is_empty());

    Ok(PrView {
        state,
        mergeable,
        ci,
        failed_checks,
        head,
        url,
    })
}

/// Fetch a required, non-null field, or a [`GhError::Parse`] (review item A: a
/// missing/null required field is an unexpected shape, not an empty state).
fn required<'a>(object: &'a Value, field: &str) -> Result<&'a Value, GhError> {
    match object.get(field) {
        Some(Value::Null) | None => Err(GhError::Parse(format!(
            "required field `{field}` was missing or null"
        ))),
        Some(value) => Ok(value),
    }
}

/// GitHub's `state` string → the observed lifecycle state. `OPEN`/`CLOSED`/
/// `MERGED` are the states `gh` returns; anything else folds to `Other`, which
/// never fires a merge edge — the same fail-safe stance as [`parse_mergeable`]'s
/// UNKNOWN, so an unmodelled future value cannot spuriously report a merge.
fn parse_state(value: &str) -> PrStateObserved {
    match value {
        "OPEN" => PrStateObserved::Open,
        "CLOSED" => PrStateObserved::Closed,
        "MERGED" => PrStateObserved::Merged,
        _ => PrStateObserved::Other,
    }
}

/// GitHub's `mergeable` string → the three-state observed value. `MERGEABLE`/
/// `CONFLICTING` are the known states; anything else (`UNKNOWN`, or a value a
/// future GitHub adds) folds to `Unknown`, which never fires — fail-safe.
fn parse_mergeable(value: &str) -> MergeableObserved {
    match value {
        "MERGEABLE" => MergeableObserved::Mergeable,
        "CONFLICTING" => MergeableObserved::Conflicting,
        _ => MergeableObserved::Unknown,
    }
}

/// Parse a REST list body and return its highest integer `id`. A present, empty
/// array `[]` is a real "nothing yet" → `0`. A non-array body, or an element
/// without an integer `id`, is an unexpected shape → [`GhError::Parse`] (review
/// item A: never fail-open).
fn parse_max_id(label: &str, body: &str) -> Result<u64, GhError> {
    let value: Value = serde_json::from_str(body)
        .map_err(|err| GhError::Parse(format!("{label} list was not JSON: {err}")))?;
    let items = value
        .as_array()
        .ok_or_else(|| GhError::Parse(format!("{label} list was not a JSON array")))?;
    let mut max = 0u64;
    for item in items {
        let id = item
            .get("id")
            .and_then(Value::as_u64)
            .ok_or_else(|| GhError::Parse(format!("{label} item had no integer `id`")))?;
        max = max.max(id);
    }
    Ok(max)
}

/// Reduce gh's `statusCheckRollup` array to a whole-PR rollup + the checks that are
/// currently failing (card-10 decision 3).
fn reduce_ci(checks: &[Value]) -> (CiRollup, Vec<FailedCheck>) {
    if checks.is_empty() {
        return (CiRollup::None, Vec::new());
    }
    let mut any_pending = false;
    let mut failed = Vec::new();
    for check in checks {
        match classify_check(check) {
            CheckOutcome::Failing => failed.push(FailedCheck {
                name: check_name(check),
                url: check_url(check),
            }),
            CheckOutcome::Pending => any_pending = true,
            CheckOutcome::Success => {}
        }
    }
    let rollup = if !failed.is_empty() {
        CiRollup::Failure
    } else if any_pending {
        CiRollup::Pending
    } else {
        CiRollup::Success
    };
    (rollup, failed)
}

/// Per-check outcome we fold into the rollup.
enum CheckOutcome {
    Failing,
    Pending,
    Success,
}

/// Classify one `statusCheckRollup` entry. Handles both shapes gh returns: a
/// CheckRun (`status` + `conclusion`) and a StatusContext (`state`).
fn classify_check(check: &Value) -> CheckOutcome {
    if let Some(conclusion) = check.get("conclusion").and_then(Value::as_str)
        && !conclusion.is_empty()
    {
        return match conclusion {
            "SUCCESS" | "NEUTRAL" | "SKIPPED" => CheckOutcome::Success,
            "FAILURE" | "TIMED_OUT" | "CANCELLED" | "ACTION_REQUIRED" | "STARTUP_FAILURE"
            | "STALE" => CheckOutcome::Failing,
            _ => CheckOutcome::Pending,
        };
    }
    if let Some(status) = check.get("status").and_then(Value::as_str) {
        // A CheckRun that has not COMPLETED (or completed without a conclusion,
        // which is anomalous) is pending — fail safe, never counted as failing.
        if status != "COMPLETED" {
            return CheckOutcome::Pending;
        }
        return CheckOutcome::Pending;
    }
    match check.get("state").and_then(Value::as_str) {
        Some("SUCCESS") => CheckOutcome::Success,
        Some("FAILURE") | Some("ERROR") => CheckOutcome::Failing,
        _ => CheckOutcome::Pending,
    }
}

/// A check's display name: CheckRun `name`, else StatusContext `context`, else a
/// stable placeholder so a failed-but-unnamed check still surfaces.
fn check_name(check: &Value) -> String {
    check
        .get("name")
        .and_then(Value::as_str)
        .or_else(|| check.get("context").and_then(Value::as_str))
        .unwrap_or("unknown-check")
        .to_string()
}

/// Where a check reports: `detailsUrl` on a CheckRun, `targetUrl` on a
/// StatusContext, and `None` when neither is present or either is blank.
///
/// This is the link an agent follows to the *actual* failure — the run's own log
/// page — rather than back to the PR it was already looking at.
fn check_url(check: &Value) -> Option<String> {
    ["detailsUrl", "targetUrl"]
        .iter()
        .find_map(|field| check.get(field).and_then(Value::as_str))
        .filter(|url| !url.is_empty())
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn output(success: bool, stdout: &str, stderr: &str) -> GetOutput {
        GetOutput {
            success,
            stdout: stdout.to_string(),
            stderr: stderr.to_string(),
        }
    }

    /// Every way a `gh api --include` GET can come back, and what each must mean.
    /// The status line decides a 304 even though `gh` exits 1 on one; any other
    /// failure keeps the stderr classification the rest of the adapter relies on;
    /// and a zero exit that is not a 2xx response is never read as a body.
    #[test]
    fn interpret_get_decides_from_the_status_line_then_stderr() {
        let ok = output(true, "HTTP/2.0 200 OK\nEtag: W/\"t\"\r\n\r\n[]", "");
        assert_eq!(
            interpret_get("p", &ok).unwrap(),
            Conditional::Fresh(Fresh {
                etag: Some(ETag("W/\"t\"".to_string())),
                body: "[]".to_string(),
            })
        );

        let not_modified = output(false, "HTTP/2.0 304 Not Modified\n\r\n", "gh: HTTP 304");
        assert_eq!(
            interpret_get("p", &not_modified).unwrap(),
            Conditional::NotModified
        );

        let rate_limited = output(
            false,
            "HTTP/2.0 403 Forbidden\nX-Ratelimit-Remaining: 0\r\n\r\n{}",
            "gh: API rate limit exceeded for user ID 1.",
        );
        assert!(matches!(
            interpret_get("p", &rate_limited),
            Err(GhError::RateLimited(_))
        ));

        let logged_out = output(
            false,
            "",
            "To get started with GitHub CLI, please run: gh auth login",
        );
        assert!(matches!(
            interpret_get("p", &logged_out),
            Err(GhError::AuthMissing(_))
        ));

        let server_error = output(false, "HTTP/2.0 502 Bad Gateway\n\r\n", "gh: HTTP 502");
        assert!(
            matches!(interpret_get("p", &server_error), Err(GhError::Failed(_))),
            "a non-304 failure keeps the stderr classification"
        );

        for (case, stdout) in [
            (
                "a zero exit with a non-2xx status",
                "HTTP/2.0 404 Not Found\n\r\n{}",
            ),
            ("a zero exit with no status line", "[{\"id\":1}]"),
        ] {
            assert!(
                matches!(
                    interpret_get("p", &output(true, stdout, "")),
                    Err(GhError::Parse(_))
                ),
                "{case} must be a transient parse error"
            );
        }
    }

    /// The framing `gh api --include` printed against api.github.com (gh 2.105.0):
    /// `\n` after the status line, `\r\n` after each header and the blank line.
    #[test]
    fn parses_included_output_as_gh_prints_it() {
        let out = "HTTP/2.0 200 OK\nCache-Control: private, max-age=60\r\nEtag: W/\"5d33\"\r\nX-Ratelimit-Remaining: 3680\r\n\r\n[{\"id\":3}]";
        assert_eq!(
            parse_included(out),
            Some(Included {
                status: 200,
                etag: Some(ETag("W/\"5d33\"".to_string())),
                body: "[{\"id\":3}]",
            })
        );

        let not_modified = "HTTP/2.0 304 Not Modified\nEtag: \"5d33\"\r\n\r\n";
        let parsed = parse_included(not_modified).expect("a 304 parses");
        assert_eq!(parsed.status, 304);
        assert_eq!(parsed.body, "");
    }

    /// Header names are case-insensitive, a response may carry no tag, and output
    /// that does not open with a status line is not a response at all, so it can
    /// never be mistaken for a 304.
    #[test]
    fn parse_included_handles_case_absence_and_garbage() {
        let lower = parse_included("HTTP/1.1 200 OK\r\netag: \"a\"\r\n\r\n[]").unwrap();
        assert_eq!(lower.etag, Some(ETag("\"a\"".to_string())));
        assert_eq!(lower.body, "[]");

        let untagged = parse_included("HTTP/2.0 200 OK\nServer: x\r\n\r\n[]").unwrap();
        assert_eq!(untagged.etag, None);

        let bare = parse_included("HTTP/2.0 200\nEtag:   \r\n\r\n[]").unwrap();
        assert_eq!(bare.status, 200, "a status line without a reason phrase");
        assert_eq!(bare.etag, None, "a blank tag is no tag");

        let headers_only = parse_included("HTTP/2.0 304 Not Modified\nEtag: \"a\"\r\n").unwrap();
        assert_eq!(headers_only.status, 304, "no blank line after the headers");
        assert_eq!(headers_only.body, "");

        let blank_lines_in_body =
            parse_included("HTTP/2.0 200 OK\nEtag: \"a\"\r\n\r\n\r\n[\r\n\r\n]").unwrap();
        assert_eq!(
            blank_lines_in_body.body, "\r\n[\r\n\r\n]",
            "only the first blank line ends the headers"
        );

        assert_eq!(parse_included("[{\"id\":1}]"), None);
        assert_eq!(parse_included(""), None);
        assert_eq!(parse_included("HTTP/2.0 abc\n\r\n"), None);
    }

    #[test]
    fn classifies_rate_limit_before_anything_else() {
        let err = classify_failure("gh: API rate limit exceeded for user ID 1.");
        assert!(matches!(err, GhError::RateLimited(_)));
    }

    #[test]
    fn classifies_auth_missing() {
        let err = classify_failure(
            "gh: To get started with GitHub CLI, please run: gh auth login\nexit status 4",
        );
        assert!(matches!(err, GhError::AuthMissing(_)));
    }

    #[test]
    fn classifies_other_failure() {
        let err = classify_failure("gh: could not resolve to a Repository with the name 'x/y'.");
        assert!(matches!(err, GhError::Failed(_)));
    }

    #[test]
    fn parses_a_clean_mergeable_pr() {
        let view = r#"{
            "headRefOid": "c434be7caa0000000000000000000000000000aa",
            "state": "OPEN",
            "mergeable": "MERGEABLE",
            "url": "https://github.com/acme/web/pull/42",
            "statusCheckRollup": [
                {"__typename": "CheckRun", "name": "build", "status": "COMPLETED", "conclusion": "SUCCESS"}
            ]
        }"#;
        let pr = parse_pr_view(view).unwrap();
        assert_eq!(pr.state, PrStateObserved::Open);
        assert_eq!(pr.mergeable, MergeableObserved::Mergeable);
        assert_eq!(pr.ci, CiRollup::Success);
        assert!(pr.failed_checks.is_empty());
        assert_eq!(
            pr.url.as_deref(),
            Some("https://github.com/acme/web/pull/42")
        );
    }

    /// A failing check carries where it reports, so the event can point at the run
    /// rather than back at the PR.
    #[test]
    fn parses_conflicting_with_failing_and_pending_checks() {
        let view = r#"{
            "headRefOid": "c434be7caa0000000000000000000000000000aa",
            "state": "OPEN",
            "mergeable": "CONFLICTING",
            "statusCheckRollup": [
                {"__typename": "CheckRun", "name": "build", "status": "COMPLETED", "conclusion": "FAILURE",
                 "detailsUrl": "https://github.com/acme/web/actions/runs/9/job/2"},
                {"__typename": "CheckRun", "name": "test", "status": "IN_PROGRESS", "conclusion": ""},
                {"__typename": "StatusContext", "context": "ci/legacy", "state": "SUCCESS"}
            ]
        }"#;
        let pr = parse_pr_view(view).unwrap();
        assert_eq!(pr.mergeable, MergeableObserved::Conflicting);
        assert_eq!(pr.ci, CiRollup::Failure);
        assert_eq!(
            pr.failed_checks,
            vec![FailedCheck {
                name: "build".to_string(),
                url: Some("https://github.com/acme/web/actions/runs/9/job/2".to_string()),
            }]
        );
    }

    /// The two shapes gh returns report their URL under different keys, and a check
    /// that reports neither is still a failing check — just one with nowhere to send
    /// the reader.
    #[test]
    fn a_failing_check_takes_its_url_from_either_shape_or_none() {
        let view = r#"{
            "headRefOid": "c434be7caa0000000000000000000000000000aa",
            "state": "OPEN",
            "mergeable": "MERGEABLE",
            "statusCheckRollup": [
                {"__typename": "StatusContext", "context": "ci/legacy", "state": "FAILURE",
                 "targetUrl": "https://ci.example.com/build/9"},
                {"__typename": "CheckRun", "name": "lint", "status": "COMPLETED",
                 "conclusion": "FAILURE", "detailsUrl": ""}
            ]
        }"#;
        let pr = parse_pr_view(view).unwrap();
        assert_eq!(pr.ci, CiRollup::Failure);
        assert_eq!(
            pr.failed_checks,
            vec![
                FailedCheck {
                    name: "ci/legacy".to_string(),
                    url: Some("https://ci.example.com/build/9".to_string()),
                },
                FailedCheck::new("lint"),
            ]
        );
    }

    /// **A missing url must never cost an edge.** It is decoration on the event, not
    /// a signal that drives one — so unlike `state`/`mergeable`/`statusCheckRollup`
    /// (review item A) its absence parses cleanly and simply yields no link.
    #[test]
    fn a_missing_url_is_not_a_parse_error() {
        let pr =
            parse_pr_view(r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"OPEN","mergeable":"MERGEABLE","statusCheckRollup":[]}"#)
                .unwrap();
        assert_eq!(pr.url, None);

        let pr = parse_pr_view(
            r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"OPEN","mergeable":"MERGEABLE","statusCheckRollup":[],"url":""}"#,
        )
        .unwrap();
        assert_eq!(pr.url, None, "a blank url is no url");
    }

    #[test]
    fn empty_rollup_is_ci_none() {
        let view = r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"OPEN","mergeable":"MERGEABLE","statusCheckRollup":[]}"#;
        assert_eq!(parse_pr_view(view).unwrap().ci, CiRollup::None);
    }

    /// A merged PR: `state` is MERGED, and `mergeable` is typically UNKNOWN once
    /// GitHub stops recomputing it — the merge signal must not depend on
    /// mergeability still being known.
    #[test]
    fn parses_a_merged_pr_even_with_unknown_mergeable() {
        let view = r#"{
            "headRefOid": "c434be7caa0000000000000000000000000000aa",
            "state": "MERGED",
            "mergeable": "UNKNOWN",
            "statusCheckRollup": []
        }"#;
        let pr = parse_pr_view(view).unwrap();
        assert_eq!(pr.state, PrStateObserved::Merged);
        assert_eq!(pr.mergeable, MergeableObserved::Unknown);
    }

    /// The head drives an edge, so like `state` it is required (review item A):
    /// missing, null or not a full SHA skips the poll rather than reading as a
    /// push to nowhere.
    #[test]
    fn a_missing_or_malformed_head_is_a_parse_error() {
        let pr = parse_pr_view(
            r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"OPEN","mergeable":"MERGEABLE","statusCheckRollup":[]}"#,
        )
        .unwrap();
        assert_eq!(pr.head.as_str(), "c434be7caa0000000000000000000000000000aa");
        for view in [
            r#"{"state":"OPEN","mergeable":"MERGEABLE","statusCheckRollup":[]}"#,
            r#"{"headRefOid":null,"state":"OPEN","mergeable":"MERGEABLE","statusCheckRollup":[]}"#,
            r#"{"headRefOid":"c434be7","state":"OPEN","mergeable":"MERGEABLE","statusCheckRollup":[]}"#,
            r#"{"headRefOid":7,"state":"OPEN","mergeable":"MERGEABLE","statusCheckRollup":[]}"#,
        ] {
            assert!(
                matches!(parse_pr_view(view), Err(GhError::Parse(_))),
                "{view}"
            );
        }
    }

    #[test]
    fn parses_state_variants_and_folds_unknown_to_other() {
        assert_eq!(parse_state("OPEN"), PrStateObserved::Open);
        assert_eq!(parse_state("CLOSED"), PrStateObserved::Closed);
        assert_eq!(parse_state("MERGED"), PrStateObserved::Merged);
        assert_eq!(parse_state("SOMETHING_NEW"), PrStateObserved::Other);
    }

    /// Review item A applies to `state` too: a missing/null state is a transient
    /// Parse error, never a silent default (which could mask a merge either way).
    #[test]
    fn missing_state_is_a_parse_error() {
        let err = parse_pr_view(r#"{"mergeable":"MERGEABLE","statusCheckRollup":[]}"#).unwrap_err();
        assert!(matches!(err, GhError::Parse(_)), "missing state");
        let err = parse_pr_view(r#"{"state":null,"mergeable":"MERGEABLE","statusCheckRollup":[]}"#)
            .unwrap_err();
        assert!(matches!(err, GhError::Parse(_)), "null state");
    }

    /// Review item A: a missing/null required field is a Parse error (transient),
    /// NOT a silent fail-open to a default.
    #[test]
    fn missing_mergeable_is_a_parse_error() {
        let err = parse_pr_view(r#"{"state":"OPEN","statusCheckRollup":[]}"#).unwrap_err();
        assert!(matches!(err, GhError::Parse(_)), "missing mergeable");
        let err = parse_pr_view(r#"{"state":"OPEN","mergeable":null,"statusCheckRollup":[]}"#)
            .unwrap_err();
        assert!(matches!(err, GhError::Parse(_)), "null mergeable");
    }

    #[test]
    fn missing_or_null_rollup_is_a_parse_error() {
        let err = parse_pr_view(r#"{"state":"OPEN","mergeable":"MERGEABLE"}"#).unwrap_err();
        assert!(matches!(err, GhError::Parse(_)), "missing rollup");
        let err =
            parse_pr_view(r#"{"state":"OPEN","mergeable":"MERGEABLE","statusCheckRollup":null}"#)
                .unwrap_err();
        assert!(matches!(err, GhError::Parse(_)), "null rollup");
        let err =
            parse_pr_view(r#"{"state":"OPEN","mergeable":"MERGEABLE","statusCheckRollup":{}}"#)
                .unwrap_err();
        assert!(matches!(err, GhError::Parse(_)), "non-array rollup");
    }

    #[test]
    fn empty_list_is_zero_but_non_array_is_a_parse_error() {
        assert_eq!(parse_max_id("reviews", "[]").unwrap(), 0);
        assert_eq!(
            parse_max_id("reviews", "[{\"id\":3},{\"id\":9}]").unwrap(),
            9
        );
        assert!(matches!(
            parse_max_id("reviews", "null").unwrap_err(),
            GhError::Parse(_)
        ));
        assert!(matches!(
            parse_max_id("reviews", "{\"message\":\"Not Found\"}").unwrap_err(),
            GhError::Parse(_)
        ));
        assert!(
            matches!(
                parse_max_id("reviews", "[{\"body\":\"no id\"}]").unwrap_err(),
                GhError::Parse(_)
            ),
            "an item without an integer id is an unexpected shape"
        );
    }
}

//! End-to-end acceptance tests for the github-pr adapter (card 10), driving the
//! REAL built binary against a FAKE `gh` that emits recorded fixtures for a
//! sequence of polls (card-10 decision 2: `gh` is injectable via `MAILBOX_GH_BIN`
//! so the whole poll→diff→publish loop runs with no network or auth).
//!
//! Proves the acceptance criteria at the adapter boundary:
//! - ac-10-1: baseline on the first poll (no publishes); a conflict, a review,
//!   and a CI transition each publish EXACTLY ONCE; a stable state re-fires nothing.
//! - ac-10-2: restart with the persisted baseline injected → NO duplicate events.
//! - ac-10-3: UNKNOWN mergeable flapping → ZERO events.
//! - ac-10-4: a rate-limit response triggers backoff + retry, NOT a tight loop.
//! - review item A: a partial/garbage gh body (exit 0) → zero false edges, the
//!   injected baseline is NOT reset, the poll is skipped (not fatal); a persistent
//!   partial → eventual non-zero exit.
//! - review item G: a persistent rate limit → eventual non-zero exit (surfaced).
//! - gh auth missing → the adapter exits NON-ZERO.
//!
//! Each poll makes four `gh` calls in order — `pr view` (mergeability + CI) then
//! three REST list endpoints (`reviews`, issue `comments`, review-thread
//! `comments`), which return integer ids for the monotonic-cursor diff. The fake
//! dispatches on the subcommand + path and keeps a per-sequence counter, clamping
//! to the last fixture so an extra poll repeats the tail rather than erroring.
//!
//! Determinism (no flaky sleeps): every run is bounded by `max_polls`, so the
//! adapter exits on its own and we read its full stdout.

use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Instant;

use serde_json::{Value, json};
use tempfile::TempDir;

/// The freshly built adapter binary under test.
fn adapter_bin() -> &'static str {
    env!("CARGO_BIN_EXE_mailbox-github-pr-adapter")
}

/// The shared fake `gh`; its header says what it emulates.
const FAKE_GH: &str = include_str!("fake-gh.sh");

/// A test harness: a fixture dir plus the fake `gh` script, both in a tempdir.
struct FakeGh {
    dir: TempDir,
    script: PathBuf,
}

impl FakeGh {
    fn new() -> Self {
        let dir = TempDir::new().expect("tempdir");
        let script = dir.path().join("fake-gh.sh");
        std::fs::write(&script, FAKE_GH).expect("write fake gh");
        let mut perms = std::fs::metadata(&script).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&script, perms).expect("chmod fake gh");
        // Default: every review/comment/thread list is empty; the clamp repeats it
        // for all polls, so tests only script the sequences they care about.
        for seq in ["reviews", "issue_comments", "thread_comments"] {
            std::fs::write(dir.path().join(format!("{seq}.0")), "[]").expect("write default list");
        }
        FakeGh { dir, script }
    }

    /// Write a fixture for sequence `seq` at poll index `i`.
    fn fixture(&self, seq: &str, i: usize, body: &str) -> &Self {
        std::fs::write(self.dir.path().join(format!("{seq}.{i}")), body).expect("write fixture");
        self
    }

    fn pr(&self, i: usize, body: &str) -> &Self {
        self.fixture("pr", i, body)
    }

    fn reviews(&self, i: usize, body: &str) -> &Self {
        self.fixture("reviews", i, body)
    }

    /// The HTTP status the fake answered each call to list `seq` with, in order:
    /// `200` is a billed body, `304` an unchanged list GitHub does not bill.
    fn billing(&self, seq: &str) -> Vec<u16> {
        std::fs::read_to_string(self.dir.path().join(format!("billing.{seq}")))
            .unwrap_or_default()
            .lines()
            .map(|line| line.parse().expect("billing line is a status"))
            .collect()
    }

    /// Write a `pr` directive fixture (`@AUTH` / `@RATE`) for poll index `i`.
    fn pr_directive(&self, i: usize, directive: &str) -> &Self {
        self.fixture("pr", i, directive)
    }

    /// How many times the fake's `pr` subcommand was invoked (for the rate-limit
    /// "did it retry, not spin" assertion).
    fn pr_call_count(&self) -> u64 {
        std::fs::read_to_string(self.dir.path().join("counter.pr"))
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0)
    }

    fn script(&self) -> &Path {
        &self.script
    }

    fn dir(&self) -> &Path {
        self.dir.path()
    }
}

/// A completed adapter run: exit code + parsed stdout lines.
struct RunResult {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

impl RunResult {
    fn messages(&self) -> Vec<Value> {
        self.stdout
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| {
                serde_json::from_str(l).unwrap_or_else(|e| panic!("bad stdout line {l:?}: {e}"))
            })
            .collect()
    }

    fn edge_count(&self, edge: &str) -> usize {
        self.messages()
            .iter()
            .filter(|m| m["type"] == "publish" && m["body"]["edge"] == edge)
            .count()
    }

    fn publish_count(&self) -> usize {
        self.messages()
            .iter()
            .filter(|m| m["type"] == "publish")
            .count()
    }

    fn baseline_count(&self) -> usize {
        self.messages()
            .iter()
            .filter(|m| m["type"] == "baseline")
            .count()
    }

    fn last_baseline(&self) -> Option<Value> {
        self.messages()
            .into_iter()
            .rfind(|m| m["type"] == "baseline")
            .map(|m| m["value"].clone())
    }
}

/// Run the adapter binary against `fake` with a given config, and return its exit
/// + output. Extra env vars are applied last.
fn run_adapter(fake: &FakeGh, config: Value, extra_env: &[(&str, &str)]) -> RunResult {
    let mut child = Command::new(adapter_bin())
        .env("MAILBOX_GH_BIN", fake.script())
        .env("MAILBOX_FAKE_GH_DIR", fake.dir())
        .env("RUST_LOG", "error")
        .envs(extra_env.iter().copied())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn adapter");

    let line = format!("{}\n", serde_json::to_string(&config).unwrap());
    child
        .stdin
        .take()
        .expect("adapter stdin")
        .write_all(line.as_bytes())
        .expect("write config");

    let mut stdout = String::new();
    child
        .stdout
        .take()
        .expect("adapter stdout")
        .read_to_string(&mut stdout)
        .expect("read stdout");
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .expect("adapter stderr")
        .read_to_string(&mut stderr)
        .expect("read stderr");

    let status = child.wait().expect("wait adapter");
    RunResult {
        code: status.code(),
        stdout,
        stderr,
    }
}

/// A base config for `octocat/hello-world#42` polling fast.
fn config(max_polls: u64, baseline: Value) -> Value {
    json!({
        "topic": "github.pr.octocat/hello-world#42",
        "owner": "octocat",
        "repo": "hello-world",
        "number": 42,
        "interval_ms": 5,
        "baseline": baseline,
        "max_polls": max_polls,
    })
}

// pr-view fixtures (state + mergeable + statusCheckRollup — reviews/comments come
// from the REST endpoints now). All OPEN unless a test drives a merge.
fn pr_mergeable_ci_success() -> &'static str {
    r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"OPEN","mergeable":"MERGEABLE","url":"https://github.com/acme/web/pull/42","statusCheckRollup":[{"__typename":"CheckRun","name":"build","status":"COMPLETED","conclusion":"SUCCESS"}]}"#
}
fn pr_conflicting_ci_success() -> &'static str {
    r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"OPEN","mergeable":"CONFLICTING","url":"https://github.com/acme/web/pull/42","statusCheckRollup":[{"__typename":"CheckRun","name":"build","status":"COMPLETED","conclusion":"SUCCESS"}]}"#
}
/// The failing check reports where it ran, which is what a CI subject links to.
fn pr_conflicting_ci_failure() -> &'static str {
    r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"OPEN","mergeable":"CONFLICTING","url":"https://github.com/acme/web/pull/42","statusCheckRollup":[{"__typename":"CheckRun","name":"build","status":"COMPLETED","conclusion":"FAILURE","detailsUrl":"https://github.com/acme/web/actions/runs/9/job/2"}]}"#
}
/// A merged PR as `gh` reports it: `state` MERGED, `mergeable` gone UNKNOWN.
fn pr_merged() -> &'static str {
    r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"MERGED","mergeable":"UNKNOWN","url":"https://github.com/acme/web/pull/42","statusCheckRollup":[{"__typename":"CheckRun","name":"build","status":"COMPLETED","conclusion":"SUCCESS"}]}"#
}

// ==== ac-10-1: baseline first, then conflict / review / CI each fire once =======

#[test]
fn ac10_1_baseline_then_each_transition_fires_exactly_once() {
    let fake = FakeGh::new();
    // pr: clean → conflicting → conflicting → conflicting+CI-failure (poll4 clamps
    // to poll3 = a stable failure state → no further edge).
    fake.pr(0, pr_mergeable_ci_success());
    fake.pr(1, pr_conflicting_ci_success());
    fake.pr(2, pr_conflicting_ci_success());
    fake.pr(3, pr_conflicting_ci_failure());
    // reviews: empty until poll2 introduces a new review (id 100); clamp repeats.
    fake.reviews(0, "[]");
    fake.reviews(1, "[]");
    fake.reviews(2, r#"[{"id":100}]"#);

    let result = run_adapter(&fake, config(5, Value::Null), &[]);
    assert_eq!(
        result.code,
        Some(0),
        "clean exit; stderr: {}",
        result.stderr
    );

    assert_eq!(
        result.edge_count("mergeable_conflicting"),
        1,
        "conflict fires exactly once"
    );
    assert_eq!(
        result.edge_count("new_reviews"),
        1,
        "a review transition fires exactly once"
    );
    assert_eq!(
        result.edge_count("ci_failure"),
        1,
        "a CI transition into failure fires exactly once"
    );
    assert_eq!(
        result.publish_count(),
        3,
        "exactly three edges total (first poll baselined, last poll was stable)"
    );

    // The CI edge carries the newly-failed check name + the rollup (item J data).
    let ci = result
        .messages()
        .into_iter()
        .find(|m| m["body"]["edge"] == "ci_failure")
        .expect("a ci_failure event");
    assert_eq!(ci["body"]["rollup"], "failure");
    assert_eq!(ci["body"]["previous"], "success");
    assert_eq!(
        ci["body"]["newly_failed"],
        json!([{"name": "build", "url": "https://github.com/acme/web/actions/runs/9/job/2"}])
    );
    // …and the subject the agent will actually be woken with: what broke, and the
    // run that broke — not "mail on this PR" (ADR-0022).
    assert_eq!(ci["subject"]["text"], "CI failed: build");
    assert_eq!(
        ci["subject"]["link"],
        "https://github.com/acme/web/actions/runs/9/job/2"
    );

    // The new-review edge carries the id delta.
    let review = result
        .messages()
        .into_iter()
        .find(|m| m["body"]["edge"] == "new_reviews")
        .expect("a new_reviews event");
    assert_eq!(review["body"]["previous_max_id"], 0);
    assert_eq!(review["body"]["current_max_id"], 100);
    // Its subject links to that review, not to the PR — the id delta in the body is
    // for a program, the permalink is for whoever has to go and look.
    assert_eq!(review["subject"]["text"], "new review");
    assert_eq!(
        review["subject"]["link"],
        "https://github.com/acme/web/pull/42#pullrequestreview-100"
    );

    let baseline = result.last_baseline().expect("a persisted baseline");
    assert_eq!(baseline["mergeable"], "conflicting");
    assert_eq!(baseline["ci"], "failure");
    assert_eq!(baseline["max_review_id"], 100);
}

// ==== ac-10-2: restart with the persisted baseline → no duplicate events ========

#[test]
fn ac10_2_restart_with_persisted_baseline_refires_nothing() {
    let first = FakeGh::new();
    first.pr(0, pr_mergeable_ci_success());
    first.pr(1, pr_conflicting_ci_success());
    let run1 = run_adapter(&first, config(2, Value::Null), &[]);
    assert_eq!(run1.code, Some(0));
    assert_eq!(
        run1.edge_count("mergeable_conflicting"),
        1,
        "run #1 fires the conflict once"
    );
    let persisted = run1
        .last_baseline()
        .expect("run #1 persisted a baseline via protocol");
    assert_eq!(persisted["mergeable"], "conflicting");

    // Run #2 (the "restart"): a FRESH fake whose very first poll is the SAME
    // conflicting state, with run #1's baseline injected. Re-fires NOTHING.
    let second = FakeGh::new();
    second.pr(0, pr_conflicting_ci_success());
    second.pr(1, pr_conflicting_ci_success());
    let run2 = run_adapter(&second, config(2, persisted), &[]);
    assert_eq!(run2.code, Some(0), "stderr: {}", run2.stderr);
    assert_eq!(
        run2.publish_count(),
        0,
        "a restart from the persisted baseline must not re-fire already-baselined edges"
    );
}

// ==== merge: fires exactly once, and a restart re-fires nothing =================

#[test]
fn merge_fires_once_and_does_not_refire_on_restart() {
    let fake = FakeGh::new();
    // open → open → merged (poll3+ clamp to the merged state → no further edge).
    fake.pr(0, pr_mergeable_ci_success());
    fake.pr(1, pr_mergeable_ci_success());
    fake.pr(2, pr_merged());

    let result = run_adapter(&fake, config(4, Value::Null), &[]);
    assert_eq!(
        result.code,
        Some(0),
        "clean exit; stderr: {}",
        result.stderr
    );
    assert_eq!(
        result.edge_count("pr_merged"),
        1,
        "a merge fires exactly once across repeated merged polls"
    );

    let merged = result
        .messages()
        .into_iter()
        .find(|m| m["body"]["edge"] == "pr_merged")
        .expect("a pr_merged event");
    assert_eq!(merged["body"]["source"], "github-pr");
    assert_eq!(merged["body"]["pr"], 42);

    let baseline = result.last_baseline().expect("a persisted baseline");
    assert_eq!(baseline["merged"], true, "the baseline latches merged");

    // Restart: a fresh fake whose first poll is already merged, with the persisted
    // baseline injected. The latched `merged` flag suppresses a duplicate.
    let second = FakeGh::new();
    second.pr(0, pr_merged());
    second.pr(1, pr_merged());
    let run2 = run_adapter(&second, config(2, baseline), &[]);
    assert_eq!(run2.code, Some(0), "stderr: {}", run2.stderr);
    assert_eq!(
        run2.edge_count("pr_merged"),
        0,
        "a restart from a merged baseline must not re-fire the merge"
    );
}

// ==== ac-10-3: UNKNOWN mergeable flapping → zero events ==========================

#[test]
fn ac10_3_unknown_flapping_produces_zero_events() {
    let fake = FakeGh::new();
    let unknown = r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"OPEN","mergeable":"UNKNOWN","statusCheckRollup":[]}"#;
    let mergeable = r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"OPEN","mergeable":"MERGEABLE","statusCheckRollup":[]}"#;
    fake.pr(0, mergeable);
    fake.pr(1, unknown);
    fake.pr(2, unknown);
    fake.pr(3, mergeable);
    fake.pr(4, unknown);

    let result = run_adapter(&fake, config(5, Value::Null), &[]);
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);
    assert_eq!(
        result.publish_count(),
        0,
        "UNKNOWN flapping must produce zero events"
    );
}

// ==== ac-10-4: a rate-limit response backs off + retries, not a tight loop ======

#[test]
fn ac10_4_rate_limit_backs_off_and_retries() {
    let fake = FakeGh::new();
    fake.pr_directive(0, "@RATE");
    fake.pr(1, pr_mergeable_ci_success());

    let backoff_ms = 200;
    let started = Instant::now();
    let result = run_adapter(
        &fake,
        config(1, Value::Null),
        &[("MAILBOX_GH_RATE_LIMIT_BACKOFF_MS", &backoff_ms.to_string())],
    );
    let elapsed = started.elapsed();

    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);
    assert_eq!(result.publish_count(), 0, "first poll baselines silently");
    assert!(
        elapsed.as_millis() as u64 >= backoff_ms,
        "the adapter must sleep the backoff before retrying (elapsed {elapsed:?} < {backoff_ms}ms)"
    );
    assert_eq!(
        fake.pr_call_count(),
        2,
        "exactly one retry after the rate limit — not a tight spin"
    );
}

// ==== review item G: a persistent rate limit surfaces (non-zero exit) ===========

#[test]
fn persistent_rate_limit_exits_non_zero() {
    let fake = FakeGh::new();
    // Every pr poll is rate-limited (clamped), so the retry budget is exhausted.
    fake.pr_directive(0, "@RATE");

    let result = run_adapter(
        &fake,
        config(0, Value::Null),
        &[
            ("MAILBOX_GH_RATE_LIMIT_BACKOFF_MS", "10"),
            ("MAILBOX_GH_MAX_RATE_LIMIT_RETRIES", "3"),
        ],
    );
    assert_ne!(
        result.code,
        Some(0),
        "a persistent rate limit must surface via a non-zero exit"
    );
    assert!(
        result.stderr.to_lowercase().contains("rate"),
        "the failure should mention the rate limit; stderr: {}",
        result.stderr
    );
}

// ==== review item A: a partial gh body is transient — no false edges, baseline
//      preserved, poll skipped (not fatal) ======================================

#[test]
fn partial_gh_response_is_transient_and_preserves_baseline() {
    let fake = FakeGh::new();
    // poll0: a structurally-valid-but-INCOMPLETE pr view (missing statusCheckRollup)
    // → strict parse rejects it → transient skip. poll1: a real conflicting state.
    fake.pr(0, r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"OPEN","mergeable":"MERGEABLE"}"#);
    fake.pr(1, pr_conflicting_ci_success());
    // A new review is present from the start (id 9), so the successful poll's diff
    // runs against the INJECTED cursor (5), not a reset-to-zero one.
    fake.reviews(0, r#"[{"id":9}]"#);

    // Inject a baseline that already says conflicting + max_review_id 5. If the
    // partial poll had (buggily) reset the baseline, poll1 would re-fire a conflict
    // and a new_reviews from 0; instead it must fire ONLY new_reviews 5→9.
    let injected = json!({ "mergeable": "conflicting", "max_review_id": 5 });
    let result = run_adapter(&fake, config(1, injected), &[]);

    assert_eq!(
        result.code,
        Some(0),
        "one partial response must NOT be fatal; stderr: {}",
        result.stderr
    );
    assert_eq!(
        result.edge_count("mergeable_conflicting"),
        0,
        "the injected conflicting baseline survived the transient poll (no re-fire)"
    );
    assert_eq!(
        result.edge_count("new_reviews"),
        1,
        "the diff ran against the injected cursor (5→9), proving no reset to zero"
    );
}

#[test]
fn persistent_partial_gh_response_eventually_exits_non_zero() {
    let fake = FakeGh::new();
    // Every pr poll is incomplete (clamped) → persistent transient failures.
    fake.pr(0, r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"OPEN","mergeable":"MERGEABLE"}"#);

    let result = run_adapter(
        &fake,
        config(0, Value::Null),
        &[("MAILBOX_GH_MAX_TRANSIENT_FAILURES", "3")],
    );
    assert_ne!(
        result.code,
        Some(0),
        "persistent schema drift must surface, not become a silent black hole"
    );
    assert_eq!(result.publish_count(), 0, "no false edges from a bad body");
    assert_eq!(
        result.baseline_count(),
        0,
        "and no zero-baseline was written"
    );
}

// ==== gh auth missing → the adapter exits non-zero ==============================

#[test]
fn gh_auth_missing_exits_non_zero() {
    let fake = FakeGh::new();
    fake.pr_directive(0, "@AUTH");

    let result = run_adapter(&fake, config(1, Value::Null), &[]);
    assert_ne!(
        result.code,
        Some(0),
        "gh auth missing must make the adapter exit non-zero"
    );
    assert!(
        result.stderr.to_lowercase().contains("authentication"),
        "the failure should mention authentication; stderr: {}",
        result.stderr
    );
}

// ==== github-review-requests mode (design/03) =====================================

/// A review-request config for `octocat`, polling fast.
fn review_config(max_polls: u64, baseline: Value) -> Value {
    json!({
        "kind": "github-review-requests",
        "topic": "github.review-requests.octocat",
        "login": "octocat",
        "interval_ms": 5,
        "baseline": baseline,
        "max_polls": max_polls,
    })
}

/// One `search/issues` page holding `prs` (all of them: `total_count` = its length).
fn search_page(prs: &[(&str, u64)]) -> String {
    search_page_of(prs, prs.len() as u64)
}

fn search_page_of(prs: &[(&str, u64)], total_count: u64) -> String {
    let items: Vec<Value> = prs
        .iter()
        .map(|(repo, number)| {
            json!({
                "number": number,
                "title": "a title the adapter must never publish",
                "html_url": format!("https://github.com/{repo}/pull/{number}"),
                "repository_url": format!("https://api.github.com/repos/{repo}"),
                "pull_request": { "url": format!("https://api.github.com/repos/{repo}/pulls/{number}") },
            })
        })
        .collect();
    json!({ "total_count": total_count, "incomplete_results": false, "items": items }).to_string()
}

fn review_requested(result: &RunResult) -> Vec<Value> {
    result
        .messages()
        .into_iter()
        .filter(|m| m["type"] == "publish" && m["body"]["edge"] == "review_requested")
        .collect()
}

#[test]
fn review_requests_baseline_silently_then_wake_only_on_entry() {
    let fake = FakeGh::new();
    // Pending before the watch → new request → reviewed (gone) → still gone.
    fake.fixture("search", 0, &search_page(&[("acme/web", 1)]));
    fake.fixture(
        "search",
        1,
        &search_page(&[("acme/web", 1), ("acme/api", 7)]),
    );
    fake.fixture("search", 2, &search_page(&[("acme/api", 7)]));
    fake.fixture("search", 3, &search_page(&[("acme/api", 7)]));

    let result = run_adapter(&fake, review_config(4, Value::Null), &[]);
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);

    let fired = review_requested(&result);
    assert_eq!(
        fired.len(),
        1,
        "only the new request wakes: {}",
        result.stdout
    );
    let event = &fired[0];
    assert_eq!(event["topic"], "github.review-requests.octocat");
    assert_eq!(event["subject"]["text"], "review requested: acme/api#7");
    assert_eq!(
        event["subject"]["link"],
        "https://github.com/acme/api/pull/7"
    );
    assert_eq!(event["body"]["repo"], "acme/api");
    assert_eq!(event["body"]["pr"], 7);
    assert!(
        !result
            .stdout
            .contains("a title the adapter must never publish"),
        "pointer, not payload"
    );
    assert_eq!(result.publish_count(), 1, "leaving the set wakes nobody");

    // The search asked for open PRs requesting octocat, directly or by team.
    let args = std::fs::read_to_string(fake.dir().join("search.args")).unwrap();
    assert!(
        args.lines()
            .any(|arg| arg == "q=is:pr is:open archived:false review-requested:octocat"),
        "query args: {args}"
    );
}

/// A re-request after a review is a fresh entry; a restart from the persisted
/// baseline re-fires nothing.
#[test]
fn review_requests_re_request_wakes_and_restart_does_not_refire() {
    let fake = FakeGh::new();
    fake.fixture("search", 0, &search_page(&[("acme/web", 1)]));
    fake.fixture("search", 1, &search_page(&[]));
    fake.fixture("search", 2, &search_page(&[]));
    fake.fixture("search", 3, &search_page(&[("acme/web", 1)]));

    let first = run_adapter(&fake, review_config(4, Value::Null), &[]);
    assert_eq!(first.code, Some(0), "stderr: {}", first.stderr);
    let fired = review_requested(&first);
    assert_eq!(fired.len(), 1, "the re-request wakes: {}", first.stdout);
    assert_eq!(fired[0]["subject"]["text"], "review requested: acme/web#1");

    // Restart with what was persisted; the set is unchanged (the fake clamps to
    // its last fixture), so nothing fires.
    let baseline = first.last_baseline().expect("a baseline was persisted");
    let second = run_adapter(&fake, review_config(2, baseline), &[]);
    assert_eq!(second.code, Some(0), "stderr: {}", second.stderr);
    assert_eq!(second.publish_count(), 0, "a restart re-fires nothing");
}

/// GitHub's `incomplete_results` is a partial set: skipped, never diffed as if
/// the missing PRs had left.
#[test]
fn review_requests_incomplete_search_is_skipped_not_diffed() {
    let fake = FakeGh::new();
    fake.fixture(
        "search",
        0,
        &search_page(&[("acme/web", 1), ("acme/web", 2)]),
    );
    fake.fixture(
        "search",
        1,
        &json!({ "total_count": 0, "incomplete_results": true, "items": [] }).to_string(),
    );
    fake.fixture(
        "search",
        2,
        &search_page(&[("acme/web", 1), ("acme/web", 2)]),
    );

    let result = run_adapter(&fake, review_config(2, Value::Null), &[]);
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);
    assert_eq!(result.publish_count(), 0, "{}", result.stdout);
    assert_eq!(result.baseline_count(), 1, "only the first poll's baseline");
}

/// More than one page of requests is one observation. Each search call takes the
/// next fixture, so pages 1 and 2 of a poll are fixtures 0 and 1.
#[test]
fn review_requests_page_through_a_long_queue() {
    let fake = FakeGh::new();
    let page_one: Vec<(&str, u64)> = (1..=100).map(|n| ("acme/web", n)).collect();
    // Poll 1: 101 requests over two pages. Poll 2: the same 101 plus #500.
    fake.fixture("search", 0, &search_page_of(&page_one, 101));
    fake.fixture("search", 1, &search_page_of(&[("acme/web", 101)], 101));
    fake.fixture("search", 2, &search_page_of(&page_one, 102));
    fake.fixture(
        "search",
        3,
        &search_page_of(&[("acme/web", 101), ("acme/web", 500)], 102),
    );

    let result = run_adapter(&fake, review_config(2, Value::Null), &[]);
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);
    let fired = review_requested(&result);
    assert_eq!(fired.len(), 1, "{}", result.stdout);
    assert_eq!(fired[0]["body"]["pr"], 500);
    let args = std::fs::read_to_string(fake.dir().join("search.args")).unwrap();
    assert_eq!(
        args.lines().filter(|arg| *arg == "page=2").count(),
        2,
        "each poll fetched its second page: {args}"
    );
}

/// More pending requests than search returns cannot be watched: the adapter
/// exits non-zero (the watch shows `failed`) instead of polling again.
#[test]
fn review_requests_beyond_the_search_cap_are_fatal() {
    let fake = FakeGh::new();
    let page: Vec<(&str, u64)> = (1..=100).map(|n| ("acme/web", n)).collect();
    fake.fixture("search", 0, &search_page_of(&page, 1_001));

    let result = run_adapter(&fake, review_config(3, Value::Null), &[]);
    assert_ne!(result.code, Some(0), "stderr: {}", result.stderr);
    assert_eq!(result.publish_count(), 0);
    assert_eq!(result.baseline_count(), 0);
    let args = std::fs::read_to_string(fake.dir().join("search.args")).unwrap();
    assert_eq!(
        args.lines().filter(|arg| arg.starts_with("page=")).count(),
        1,
        "one request, then out: {args}"
    );
}

/// A set that changed between pages is a skipped poll, not a diff: the
/// baseline is kept and nothing fires when the next poll sees the full set.
#[test]
fn review_requests_set_changed_while_paging_is_skipped() {
    let fake = FakeGh::new();
    let page_one: Vec<(&str, u64)> = (1..=100).map(|n| ("acme/web", n)).collect();
    // Poll 1: 101 over two pages. Poll 2: page 2 comes back short of its count.
    // Poll 3: the same 101 again.
    fake.fixture("search", 0, &search_page_of(&page_one, 101));
    fake.fixture("search", 1, &search_page_of(&[("acme/web", 101)], 101));
    fake.fixture("search", 2, &search_page_of(&page_one, 102));
    fake.fixture("search", 3, &search_page_of(&[], 102));
    fake.fixture("search", 4, &search_page_of(&page_one, 101));
    fake.fixture("search", 5, &search_page_of(&[("acme/web", 101)], 101));

    let result = run_adapter(&fake, review_config(2, Value::Null), &[]);
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);
    assert_eq!(result.publish_count(), 0, "{}", result.stdout);
    assert_eq!(result.baseline_count(), 1, "only the first poll's baseline");
}

// ==== review-request filters (ADR-0037) =========================================

/// A review-request config for `octocat` with filters.
fn filtered_review_config(max_polls: u64, baseline: Value, filters: Value) -> Value {
    let mut config = review_config(max_polls, baseline);
    config["filters"] = filters;
    config
}

const UNFILTERED_QUERY: &str = "is:pr is:open archived:false review-requested:octocat";
const ARG_DIRECT_QUERY: &str =
    "is:pr is:open archived:false user-review-requested:octocat repo:relevanceai/arg";

fn queries_sent(fake: &FakeGh) -> Vec<String> {
    std::fs::read_to_string(fake.dir().join("search.args"))
        .unwrap()
        .lines()
        .filter_map(|arg| arg.strip_prefix("q=").map(str::to_string))
        .collect()
}

/// The filters go into the search query, so GitHub does the filtering, and the
/// persisted baseline records which query it answers.
#[test]
fn review_request_filters_narrow_the_search_query() {
    let fake = FakeGh::new();
    fake.fixture("search", 0, &search_page(&[("RelevanceAI/arg", 1)]));
    fake.fixture(
        "search",
        1,
        &search_page(&[("RelevanceAI/arg", 1), ("RelevanceAI/arg", 2)]),
    );

    let filters = json!({ "repos": ["RelevanceAI/arg"], "route": "direct" });
    let result = run_adapter(&fake, filtered_review_config(2, Value::Null, filters), &[]);
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);
    assert_eq!(queries_sent(&fake), [ARG_DIRECT_QUERY, ARG_DIRECT_QUERY]);
    assert_eq!(review_requested(&result).len(), 1, "{}", result.stdout);
    assert_eq!(
        result.last_baseline().expect("a baseline")["query"],
        ARG_DIRECT_QUERY
    );
}

/// **Changing the filters cannot fire a burst.** A baseline taken under other
/// filters describes another set; diffing against it would wake for every PR the
/// new filters let in, all already pending. The adapter re-baselines silently.
#[test]
fn a_baseline_from_other_filters_re_baselines_silently() {
    let fake = FakeGh::new();
    // Widening from arg-only/direct to unfiltered lets in two pending PRs the old
    // baseline never knew about.
    fake.fixture(
        "search",
        0,
        &search_page(&[
            ("RelevanceAI/arg", 1),
            ("RelevanceAI/api", 2),
            ("RelevanceAI/api", 3),
        ]),
    );
    let narrow =
        json!({ "requested": ["RelevanceAI/arg#1"], "leaving": [], "query": ARG_DIRECT_QUERY });

    let result = run_adapter(&fake, review_config(2, narrow), &[]);
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);
    assert_eq!(result.publish_count(), 0, "no burst: {}", result.stdout);
    let baseline = result.last_baseline().expect("re-baselined");
    assert_eq!(baseline["query"], UNFILTERED_QUERY);
    assert_eq!(baseline["requested"].as_array().unwrap().len(), 3);
}

/// A baseline persisted before filters existed has no `query`. It was taken
/// under the unfiltered query, so an unfiltered watch resumes from it (a new
/// request still wakes), and a filtered one re-baselines.
#[test]
fn a_baseline_from_before_filters_resumes_only_an_unfiltered_watch() {
    let legacy = json!({ "requested": ["acme/web#1"], "leaving": [] });

    let fake = FakeGh::new();
    fake.fixture(
        "search",
        0,
        &search_page(&[("acme/web", 1), ("acme/web", 2)]),
    );
    let resumed = run_adapter(&fake, review_config(1, legacy.clone()), &[]);
    assert_eq!(resumed.code, Some(0), "stderr: {}", resumed.stderr);
    let fired = review_requested(&resumed);
    assert_eq!(fired.len(), 1, "{}", resumed.stdout);
    assert_eq!(fired[0]["body"]["pr"], 2);
    assert_eq!(
        resumed.last_baseline().expect("a baseline")["query"],
        UNFILTERED_QUERY,
        "the next persisted baseline records its query"
    );

    let fake = FakeGh::new();
    fake.fixture(
        "search",
        0,
        &search_page(&[("acme/web", 1), ("acme/web", 2)]),
    );
    let filtered = run_adapter(
        &fake,
        filtered_review_config(1, legacy, json!({ "route": "direct" })),
        &[],
    );
    assert_eq!(filtered.code, Some(0), "stderr: {}", filtered.stderr);
    assert_eq!(filtered.publish_count(), 0, "{}", filtered.stdout);
}

/// **An unchanged list is not billed** (ADR-0035). After the first full fetch,
/// each list is requested with its last `ETag`; while it stays the same GitHub
/// answers 304, which costs no quota, and the poll reuses the id it already had.
/// A changed list is fetched in full again and its edge still fires once.
#[test]
fn unchanged_lists_are_answered_304_and_a_change_still_fires() {
    let fake = FakeGh::new();
    fake.pr(0, pr_mergeable_ci_success());
    fake.reviews(0, r#"[{"id":7}]"#);
    fake.reviews(1, r#"[{"id":7}]"#);
    fake.reviews(2, r#"[{"id":7}]"#);
    fake.reviews(3, r#"[{"id":7},{"id":8}]"#);
    fake.reviews(4, r#"[{"id":7},{"id":8}]"#);

    let result = run_adapter(&fake, config(5, Value::Null), &[]);
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);

    assert_eq!(
        fake.billing("reviews"),
        vec![200, 304, 304, 200, 304],
        "billed once to baseline, once for the change, and never while unchanged"
    );
    assert_eq!(
        fake.billing("issue_comments"),
        vec![200, 304, 304, 304, 304]
    );
    assert_eq!(
        fake.billing("thread_comments"),
        vec![200, 304, 304, 304, 304]
    );
    assert_eq!(
        result.edge_count("new_reviews"),
        1,
        "a 304 reuses the cached id, so it neither fires nor loses the later review"
    );
    assert_eq!(
        result.last_baseline().expect("a baseline")["max_review_id"],
        8
    );
}

/// **A malformed list body is never cached.** If its tag were kept, the next poll
/// would get a 304 that vouches for a body nobody parsed. Here the bad body is
/// fetched in full every time it is served, and the poll after it is too.
#[test]
fn a_malformed_list_body_is_refetched_not_vouched_for() {
    let fake = FakeGh::new();
    fake.pr(0, pr_mergeable_ci_success());
    fake.reviews(0, r#"[{"id":7}]"#);
    fake.reviews(1, r#"{"message":"oops"}"#);
    fake.reviews(2, r#"{"message":"oops"}"#);
    fake.reviews(3, r#"[{"id":7},{"id":8}]"#);

    // Two COMPLETED polls: the baseline and poll 3. Polls 1 and 2 are skipped as
    // transient and do not count.
    let result = run_adapter(&fake, config(2, Value::Null), &[]);
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);

    assert_eq!(fake.billing("reviews"), vec![200, 200, 200, 200]);
    assert_eq!(result.edge_count("new_reviews"), 1);
}

/// **A rate limit on a list keeps that list's tag.** The retry after the backoff
/// is still conditional, so an outage does not cost a billed refetch of every
/// list once it ends.
#[test]
fn a_rate_limited_list_keeps_its_tag_for_the_retry() {
    let fake = FakeGh::new();
    fake.pr(0, pr_mergeable_ci_success());
    fake.reviews(0, r#"[{"id":7}]"#);
    fake.fixture("reviews", 1, "@RATE");
    fake.reviews(2, r#"[{"id":7}]"#);

    let result = run_adapter(
        &fake,
        config(2, Value::Null),
        &[("MAILBOX_GH_RATE_LIMIT_BACKOFF_MS", "5")],
    );
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);

    // The rate-limited call is not billed (the fake exits before recording it).
    assert_eq!(fake.billing("reviews"), vec![200, 304]);
    assert_eq!(result.publish_count(), 0);
}

/// Each list has its own tag: one list changing is fetched in full while the
/// others stay 304, and the change lands on its own edge.
#[test]
fn each_list_keeps_its_own_tag() {
    let fake = FakeGh::new();
    fake.pr(0, pr_mergeable_ci_success());
    fake.fixture("issue_comments", 0, "[]");
    fake.fixture("issue_comments", 1, r#"[{"id":31}]"#);

    let result = run_adapter(&fake, config(3, Value::Null), &[]);
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);

    assert_eq!(fake.billing("issue_comments"), vec![200, 200, 304]);
    assert_eq!(fake.billing("reviews"), vec![200, 304, 304]);
    assert_eq!(fake.billing("thread_comments"), vec![200, 304, 304]);
    assert_eq!(result.edge_count("new_comments"), 1);
    assert_eq!(result.edge_count("new_reviews"), 0);
}

// ==== ADR-0036: a push publishes on the push topic, once =========================

const HEAD_A: &str = "c434be7caa0000000000000000000000000000aa";
const HEAD_B: &str = "080560882b0000000000000000000000000000bb";

/// `pr_mergeable_ci_success` with the head at `head` and CI reset to pending, as
/// a push leaves it.
fn pr_pushed_to(head: &str) -> String {
    pr_mergeable_ci_success()
        .replace(HEAD_A, head)
        .replace(r#""conclusion":"SUCCESS""#, r#""conclusion":"""#)
        .replace(r#""status":"COMPLETED""#, r#""status":"IN_PROGRESS""#)
}

fn config_with_push_topic(max_polls: u64, baseline: Value) -> Value {
    let mut config = config(max_polls, baseline);
    config["push_topic"] = json!("github.pr-push.octocat/hello-world#42");
    config
}

#[test]
fn a_push_publishes_one_head_changed_on_the_push_topic_and_nothing_else() {
    let fake = FakeGh::new();
    fake.pr(0, pr_mergeable_ci_success());
    fake.pr(1, &pr_pushed_to(HEAD_B));

    let result = run_adapter(&fake, config_with_push_topic(3, Value::Null), &[]);
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);

    let publishes: Vec<Value> = result
        .messages()
        .into_iter()
        .filter(|m| m["type"] == "publish")
        .collect();
    assert_eq!(
        publishes.len(),
        1,
        "only the push fires; CI going pending is not an edge: {publishes:?}"
    );
    let push = &publishes[0];
    assert_eq!(push["topic"], "github.pr-push.octocat/hello-world#42");
    assert_eq!(push["body"]["edge"], "head_changed");
    assert_eq!(push["body"]["previous_head"], HEAD_A);
    assert_eq!(push["body"]["head"], HEAD_B);
    assert_eq!(push["subject"]["text"], "pushed: c434be7 → 0805608");
    assert_eq!(
        push["subject"]["link"],
        format!("https://github.com/acme/web/compare/{HEAD_A}..{HEAD_B}")
    );
    assert_eq!(result.last_baseline().unwrap()["head"], HEAD_B);
}

/// A baseline persisted before heads were tracked, injected the way the
/// supervisor injects it after an upgrade: the first poll records the head and
/// publishes nothing.
#[test]
fn an_injected_baseline_without_a_head_records_it_without_firing() {
    let fake = FakeGh::new();
    fake.pr(0, &pr_pushed_to(HEAD_B));
    let legacy = json!({
        "merged": false,
        "mergeable": "mergeable",
        "max_review_id": 0,
        "max_review_thread_id": 0,
        "max_comment_id": 0,
        "ci": "pending",
        "failed_checks": []
    });

    let result = run_adapter(&fake, config_with_push_topic(2, legacy), &[]);
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);
    assert_eq!(result.publish_count(), 0, "{}", result.stdout);
    assert_eq!(result.last_baseline().unwrap()["head"], HEAD_B);
}

/// A config from a bridge that predates push topics names none. The head is
/// still tracked, so the move is not lost to the baseline, but nothing is
/// published: the bridge would reject a publish to a topic it did not bind.
#[test]
fn without_a_push_topic_a_push_is_tracked_but_not_published() {
    let fake = FakeGh::new();
    fake.pr(0, pr_mergeable_ci_success());
    fake.pr(1, &pr_pushed_to(HEAD_B));

    let result = run_adapter(&fake, config(3, Value::Null), &[]);
    assert_eq!(result.code, Some(0), "stderr: {}", result.stderr);
    assert_eq!(result.publish_count(), 0, "{}", result.stdout);
    assert_eq!(result.last_baseline().unwrap()["head"], HEAD_B);
}

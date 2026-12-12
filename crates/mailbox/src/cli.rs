//! The clap command layer: argument parsing, session resolution, output
//! formatting, and the thin edge that turns each command into a socket request
//! (or, for `serve`/`wait`, a direct call).
//!
//! This is the binary edge, so `anyhow` lives here (context-rich CLI errors);
//! the library modules it calls use typed `thiserror` errors. Logs go to stderr
//! (configured in `main`), so `--json` stdout stays clean for agents to parse.

use std::convert::Infallible;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::Context;
use clap::{Args, Parser, Subcommand};
use tracing::{debug, error, info, warn};

use mailbox::codex_threads::CodexThreads;
use mailbox::doctor::{
    DaemonHome, DaemonVerdict, FleetReport, Reachability, SessionReport, WakeVerdict,
};
use mailbox::storage::{SessionId, StorageConfig, SubscribeKind};
use mailbox::watch::PushWakes;
use mailbox_harness::hook::HookInput;
use mailbox_protocol::{
    AdapterId, CodexThreadId, GithubLogin, GithubPr, GithubRepo, Harness, RequestRoute,
    ReviewRequestFilters, SlackFilter, SlackFilters, SlackWatch, Subject, Topic, inbox_topic,
    stub_topic,
};

use crate::client::{self, ClientError};
use crate::control::{
    AgentSummary, GithubPrTarget, HistoryEvent, Request, Response, ResumeState, SessionStatus,
    StatusReport, SubscribeState, TopicStatus, UnwatchResultWire, WatchKindWire, WatchStateWire,
};
use crate::serve;

/// How a command renders its result on stdout.
///
/// A named enum rather than a bare `bool` threaded through every handler, so a
/// call site reads `OutputFormat::Json` instead of an unlabelled `true`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutputFormat {
    /// Machine-readable JSON (for agents).
    Json,
    /// Human-readable text.
    Human,
}

impl OutputFormat {
    fn from_json_flag(json: bool) -> Self {
        if json {
            OutputFormat::Json
        } else {
            OutputFormat::Human
        }
    }

    fn is_json(self) -> bool {
        matches!(self, OutputFormat::Json)
    }
}

/// The `mailbox` bridge CLI: the single user/agent/adapter entry point.
///
/// All mutating/reading commands are clients of the `mailbox serve` daemon over
/// a user-scoped Unix socket (no TCP). When the daemon is down they fail loudly
/// (ADR-0004). `wait` is the sole read-only exception: it opens the store
/// read-only and blocks on its wake FIFO, never touching the socket.
/// The version `mailbox --version` reports: the crate version plus the commit it
/// was built from (and `-dirty` for an uncommitted tree), baked in by `build.rs`.
/// Lets an installed binary be traced to a commit — a plain crate version cannot
/// distinguish a fresh build from a stale one.
pub const LONG_VERSION: &str = env!("MAILBOX_LONG_VERSION");

#[derive(Parser, Debug)]
#[command(name = "mailbox", version = LONG_VERSION, about, long_about = None)]
pub struct Cli {
    /// Emit machine-readable JSON on stdout (for agents). Human-readable
    /// otherwise. Logs always go to stderr, so JSON output is never polluted.
    #[arg(long, global = true)]
    pub json: bool,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Run the long-lived bridge daemon (owns the single writer, the socket, and
    /// the sentinel writes that wake idle sessions).
    Serve,
    /// Publish an event to a topic.
    Publish(PublishArgs),
    /// Subscribe this session to a topic (baseline-on-subscribe).
    Subscribe(TopicArgs),
    /// Unsubscribe this session from a topic.
    Unsubscribe(TopicArgs),
    /// Read this session's unread events, advancing its cursor.
    Read(ReadArgs),
    /// Watch an entity: record interest, subscribe to its topic, and (via the
    /// daemon) spawn the shared supervised poller.
    Watch(WatchArgs),
    /// Drop interest in a watch.
    Unwatch(UnwatchArgs),
    /// Show this session's identity (id + inbox topic), its watches, its
    /// subscriptions and its unread counts. The identity half needs no bridge.
    Status,
    /// Message a peer agent: publish to its inbox, stamped with your session id if
    /// you are a session (a human's message carries no reply address).
    Send(SendArgs),
    /// List the agents with a registered inbox (who you can `send` to). Marks which
    /// one is you, when you are one of them.
    Agents,
    /// List known topics with their subscriber and event counts.
    Topics(TopicsArgs),
    /// Look back through mail you have already read, without consuming anything.
    History(HistoryArgs),
    /// Report which Claude Code and Codex sessions can be woken right now, and why the
    /// others cannot. Works with no daemon.
    Doctor(DoctorArgs),
    /// Claude Code and Codex hook handlers and setup (session-start / cleanup /
    /// install-hooks / install-skills / install-inbound).
    Harness(HarnessArgs),
}

/// The env var **Claude Code exports into every tool invocation**, carrying the id of
/// the session that ran the command. It is the SINGLE source of a session's own
/// identity, so an agent learns who it is with nothing installed but the binary, and
/// there is exactly one answer to "who am I" rather than a precedence order.
///
/// There used to be a `--session` flag and a `MAILBOX_SESSION_ID` fallback ahead of
/// this. Nothing in production set either: the harness hooks read `session_id` from
/// the hook payload on stdin, adapters have no session at all, and no command acts
/// *as* another session. What the flag did do is let an agent break itself — the skill
/// carried a whole section warning against `--session "$MAILBOX_SESSION_ID"`, which in
/// an agent's shell expands to `--session ""` and bound a phantom empty session.
///
/// `mailbox doctor --session <id>` survives and is a different thing: it names another
/// session to PROBE, not an identity to act as.
const ENV_CLAUDE_SESSION: &str = "CLAUDE_CODE_SESSION_ID";

/// Codex's equivalent: the thread id of the session that ran the command (ADR-0038).
const ENV_CODEX_THREAD: &str = "CODEX_THREAD_ID";

/// Why the environment does not say which session is calling.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
enum IdentityError {
    /// One agent was started from inside the other, so it inherited a variable that is
    /// not its own, and nothing in the environment says which.
    #[error(
        "both {ENV_CLAUDE_SESSION} and {ENV_CODEX_THREAD} are set, so it is ambiguous which \
         session is calling, and the wrong one would read that session's mail. Drop the \
         one that is not you: run `env -u {ENV_CLAUDE_SESSION} mailbox ...` if you are \
         Codex, or `env -u {ENV_CODEX_THREAD} mailbox ...` if you are Claude Code"
    )]
    Ambiguous,
    #[error("{ENV_CODEX_THREAD}: {0}")]
    CodexThread(#[from] mailbox_protocol::InvalidCodexThreadId),
}

/// Resolve the calling session's own id from the environment, branding it into a
/// [`SessionId`] once here at the edge (parse, don't validate), or fail with a message
/// naming where it looked.
fn resolve_session() -> anyhow::Result<SessionId> {
    resolve_session_optional()?.context(
        "no session id: this command must run inside a Claude Code or Codex session, which \
         sets CLAUDE_CODE_SESSION_ID or CODEX_THREAD_ID. To run it by hand, set that \
         variable yourself (CLAUDE_CODE_SESSION_ID=<id> mailbox ...)",
    )
}

/// Resolve the calling session if the environment names one, WITHOUT failing when
/// it does not. It still fails when the environment names two.
///
/// For the commands where a session buys an extra, not the answer. `send` uses it to
/// stamp a reply address; `agents` uses it to mark which row is the caller; `status`
/// uses it to add the caller's own half to a bridge-global watch table.
/// None of the three is *about* the caller, so refusing to run without one would
/// refuse the human workflow — look at the bridge, look at the fleet, poke an agent —
/// for the sake of a field that command does not need. Commands that genuinely are
/// about the caller (`read`, `subscribe`, `unsubscribe`, `watch`, `unwatch`) use
/// [`resolve_session_or_fail`] instead, because "whose?" is their whole content.
fn resolve_session_optional() -> Result<Option<SessionId>, IdentityError> {
    session_from_env_values(
        &std::env::var(ENV_CLAUDE_SESSION).unwrap_or_default(),
        &std::env::var(ENV_CODEX_THREAD).unwrap_or_default(),
    )
}

/// The identity rule itself, as a pure function of the raw env values so it is
/// unit-testable without mutating process env. An empty or whitespace-only value
/// names NO session — it must never bind a phantom empty session id.
fn session_from_env_values(
    claude_session: &str,
    codex_thread: &str,
) -> Result<Option<SessionId>, IdentityError> {
    match (claude_session.trim(), codex_thread.trim()) {
        ("", "") => Ok(None),
        (claude, "") => Ok(Some(SessionId::new(claude))),
        ("", codex) => Ok(Some(SessionId::codex(&CodexThreadId::parse(codex)?))),
        _ => Err(IdentityError::Ambiguous),
    }
}

/// Wrap a raw session label into a [`SessionId`]. Infallible — the harness owns
/// the label's grammar — but expressed as a `value_parser` so clap brands it.
fn parse_session(raw: &str) -> Result<SessionId, Infallible> {
    Ok(SessionId::new(raw))
}

/// Parse a `history --since` lookback: a positive count and a unit, `2h`-style.
///
/// A bare number is REFUSED rather than assumed. `--since 30` means half a minute
/// to one reader and half an hour to another, and the cost of guessing wrong is a
/// caller who thinks they have seen everything from the last half hour. Making the
/// unit mandatory is one keystroke against a silently truncated answer.
///
/// Hand-rolled rather than pulling a duration crate: the grammar is four units and
/// the error messages are the actual product here — a parser that says which units
/// exist beats a dependency that says `invalid value`.
fn parse_lookback(raw: &str) -> Result<Duration, String> {
    let text = raw.trim();
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(|| format!("{text:?} needs a unit: s, m, h or d (e.g. 90s, 30m, 2h, 7d)"))?;
    let (count, unit) = text.split_at(split);

    let count: u64 = count
        .parse()
        .map_err(|_| format!("{text:?} must start with a whole number of units, e.g. 2h"))?;
    // A zero window can only ever return nothing, and "nothing" is the answer that
    // tells an agent its lost turn consumed nothing — so it must never be produced
    // by a typo.
    if count == 0 {
        return Err(format!(
            "{text:?} is an empty window; use a positive count, e.g. 2h"
        ));
    }
    let seconds_per = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 60 * 60,
        "d" => 24 * 60 * 60,
        other => {
            return Err(format!(
                "unknown unit {other:?}: use s, m, h or d (e.g. 90s, 30m, 2h, 7d)"
            ));
        }
    };

    // A lookback nobody could mean is a typo, not a request for the whole log, and
    // saying so beats overflowing into some arbitrary clamp.
    //
    // The ceiling is checked in MILLISECONDS, not seconds, because milliseconds are
    // what crosses the wire: a value that fits `Duration` but not a `u64` of millis
    // would be truncated later into a tiny window, and "584 million years" arriving
    // as "384ms" returns an empty page that reads as "nothing happened". This bounds
    // what THIS client sends; the daemon saturates independently
    // (`storage::history_cutoff`), because any socket client can send any `u64`.
    count
        .checked_mul(seconds_per)
        .filter(|seconds| seconds.checked_mul(1_000).is_some())
        .map(Duration::from_secs)
        .ok_or_else(|| format!("{text:?} is too long a lookback to be meaningful"))
}

/// The `harness` command group: Claude Code and Codex hook targets, and setup.
#[derive(Args, Debug)]
pub struct HarnessArgs {
    #[command(subcommand)]
    pub command: HarnessCommand,
}

#[derive(Subcommand, Debug)]
pub enum HarnessCommand {
    /// SessionStart hook: register this session's always-on agent inbox so peers can
    /// address it (ADR-0007), then resume the watches its last SessionEnd suspended
    /// (ADR-0026). Exits 0 always; it can never wake the session.
    SessionStart(HookArgs),
    /// SessionEnd hook: suspend this session's interests/subscriptions, so no poller
    /// outlives the session that wanted it; a resume of the same id restores them.
    Cleanup(HookArgs),
    /// Merge the hooks into the Claude Code settings.json, or with `--codex` into
    /// Codex's hooks.json (and print the snippet).
    InstallHooks(InstallHooksArgs),
    /// Install the embedded agent-mailbox skill into the Claude Code skills dir, or with
    /// `--codex` into the one Codex reads.
    InstallSkills(InstallSkillsArgs),
    /// Let a bypassPermissions session RECEIVE mailbox wakes on its inbox socket, by
    /// setting `crossSessionInbound: "accept"` (ADR-0020). Opt-in, never implicit.
    InstallInbound(InstallInboundArgs),
}

/// Arguments to the hook handlers.
#[derive(Args, Debug)]
pub struct HookArgs {
    /// The hook was fired by Codex, not Claude Code (ADR-0038).
    #[arg(long)]
    pub codex: bool,
}

#[derive(Args, Debug)]
pub struct InstallHooksArgs {
    /// Install Codex's hooks instead: into `$CODEX_HOME/hooks.json` (`~/.codex` when
    /// unset), created if missing. Codex asks you to review them once before they run.
    #[arg(long)]
    pub codex: bool,
    /// settings.json to merge the snippet into, created if missing. Defaults to
    /// `~/.claude/settings.json` (home from `AGENT_MAILBOX_HOME`, else `HOME`) IF
    /// that file exists — if it does not, the snippet is only printed. Unrelated
    /// settings and foreign hooks are always preserved; a re-run does not duplicate.
    /// With `--codex`, the hooks.json to use.
    #[arg(long)]
    pub settings: Option<std::path::PathBuf>,
    /// Absolute path to the `mailbox` binary the hooks invoke. Defaults to this
    /// executable's resolved path.
    #[arg(long)]
    pub mailbox_bin: Option<std::path::PathBuf>,
}

/// Arguments to `install-inbound`.
///
/// Deliberately minimal: there is exactly one thing this command does, and no flag
/// to make it do something weaker. If you do not want `accept`, do not run it.
#[derive(Args, Debug)]
pub struct InstallInboundArgs {
    /// settings.json to set the policy in, created if missing. Defaults to
    /// `~/.claude/settings.json` (home from `AGENT_MAILBOX_HOME`, else `HOME`) IF
    /// that file exists. Unrelated settings are always preserved.
    ///
    /// Prefer a per-session `--settings` file over your user settings: a user-level
    /// `accept` applies to EVERY session you run, not only the ones that subscribe.
    #[arg(long)]
    pub settings: Option<std::path::PathBuf>,
}

#[derive(Args, Debug)]
pub struct InstallSkillsArgs {
    /// Install where Codex reads skills instead: `~/.agents/skills`.
    #[arg(long)]
    pub codex: bool,
    /// Directory to install the skill(s) into. Defaults to `~/.claude/skills`
    /// (home from `AGENT_MAILBOX_HOME`, else `HOME`). Each skill lands at
    /// `<skills-dir>/<name>/SKILL.md`; nothing else is touched.
    #[arg(long)]
    pub skills_dir: Option<std::path::PathBuf>,
}

/// Arguments to `publish`.
///
/// It takes no session, by design (ADR-0018). `publish` has ONE rule — the event goes
/// to the topic and wakes every subscriber, its author included — so who is calling
/// changes nothing, and an adapter, an agent and a script an agent spawned all use
/// the same command with the same effect.
///
/// This is why there is no `--no-session` flag any more. It existed because the
/// caller's identity WAS load-bearing: Claude Code exports `$CLAUDE_CODE_SESSION_ID`
/// into every process an agent spawns, so a build script's publish was attributed to
/// the agent — which (under the old rules) gagged it behind the agent's unread mail
/// and did not wake the agent. Neither rule survives, so neither does the escape
/// hatch from them.
#[derive(Args, Debug)]
pub struct PublishArgs {
    /// Topic to publish to (e.g. `github.pr.owner/repo#42`).
    pub topic: String,
    /// JSON event body, stored verbatim and never interpreted.
    #[arg(long, default_value = "{}")]
    pub body: String,
    /// Publisher provenance label (a name, not authority).
    #[arg(long, default_value = "cli")]
    pub adapter: String,
    #[command(flatten)]
    pub subject: SubjectArgs,
}

/// The `--subject` / `--link` pair, shared by `publish` and `send`.
///
/// Defined once and flattened into both commands rather than declared twice: they
/// are two `Option<String>`s that mean entirely different things, so a hand-rolled
/// second copy is a transposition — the URL becomes the description and the
/// description is dropped as an unusable link — that compiles and fails quietly.
#[derive(Args, Debug)]
pub struct SubjectArgs {
    /// One line saying what this is, shown to subscribers when they wake.
    #[arg(long)]
    pub subject: Option<String>,
    /// A URL to the thing the subject describes. Requires `--subject`.
    #[arg(long, requires = "subject")]
    pub link: Option<String>,
}

impl SubjectArgs {
    /// Parse the flags into the [`Subject`] the wire carries, or `None` when the
    /// caller gave no `--subject`.
    ///
    /// The text is normalized by [`Subject::new`] — collapsed to one line and
    /// bounded — so what reaches the wire is what the wake will render, not what the
    /// shell handed over. An *unusable* `--link` is dropped there rather than refused
    /// here: the same degrade rule an adapter's link follows, and the CLI has no
    /// better answer than the type does.
    ///
    /// A link with no subject is refused, though, rather than silently discarded.
    /// `requires = "subject"` already stops clap producing that combination, but this
    /// struct is shared by two commands and constructible in code — so the rule lives
    /// here too, where dropping the attribute costs an error message instead of a
    /// link.
    fn parse(&self) -> anyhow::Result<Option<Subject>> {
        match (self.subject.as_deref(), self.link.as_deref()) {
            (None, Some(link)) => anyhow::bail!(
                "--link {link:?} needs a --subject: a link with nothing to describe it                  has nowhere to appear in a wake"
            ),
            (text, link) => text
                .map(|text| Subject::new(text, link).context("--subject"))
                .transpose(),
        }
    }
}

#[derive(Args, Debug)]
pub struct TopicArgs {
    /// Topic to (un)subscribe.
    pub topic: String,
}

/// Arguments to `send`: who to message, and what to say.
///
/// `--text` and `--body` are mutually exclusive: `--text` IS the shorthand for
/// `--body '{"text": "..."}'`, so accepting both would only raise the question of
/// which wins. Neither is also fine — a bare `send <target>` is a poke, and a peer
/// sending one is still identified by the `from` the bridge stamps. A HUMAN's poke
/// carries no `from` at all, so an empty body says genuinely nothing; give it a
/// `--text` if the agent is meant to act on something in particular.
///
/// `--subject` is a third, separate thing: the message text is what the recipient
/// reads on `read`, while the subject is what it sees on WAKE, before it has read
/// anything (ADR-0022). Without one, the recipient wakes knowing only that you
/// messaged it — enough to go and read, which is all a wake owes anyone.
#[derive(Args, Debug)]
pub struct SendArgs {
    /// The agent to message: a bare session id, or its full `agent.<id>` topic.
    pub target: String,
    /// Message text. Shorthand for `--body '{"text": "<s>"}'`.
    #[arg(long, conflicts_with = "body")]
    pub text: Option<String>,
    /// A JSON **object** body (stored verbatim; the bridge only adds `from`).
    #[arg(long)]
    pub body: Option<String>,
    #[command(flatten)]
    pub subject: SubjectArgs,
}

#[derive(Args, Debug)]
pub struct TopicsArgs {
    /// Only list topics starting with this prefix (e.g. `agent.`, `github.pr.`).
    #[arg(long)]
    pub prefix: Option<String>,
}

/// `history`: look back through the log without moving a cursor (ADR-0032).
///
/// The surface exists for one failure in particular: `read` advances the cursor in
/// the same transaction that returns the events, so a turn that dies after the
/// commit has consumed its mail without ever seeing it. Nothing else can hand it
/// back.
///
/// With no `--topic` it reads the caller's own subscribed topics, so an agent
/// recovering a lost turn just runs `mailbox history`. `--topic` takes ANY topic,
/// another agent's inbox included — mailboxes here are not private, and a refusal
/// that `sqlite3` steps around is advice pretending to be a boundary.
#[derive(Args, Debug)]
pub struct HistoryArgs {
    /// One topic to look back through, instead of every topic you subscribe to.
    /// Any topic, including another agent's `agent.<id>` inbox.
    #[arg(long)]
    pub topic: Option<String>,
    /// Only events from the last <SINCE>, e.g. `90s`, `30m`, `2h`, `7d`.
    #[arg(long, value_parser = parse_lookback)]
    pub since: Option<Duration>,
    /// Maximum events to return, newest first (bridge default if omitted).
    #[arg(long)]
    pub limit: Option<u32>,
}

#[derive(Args, Debug)]
pub struct DoctorArgs {
    /// Report only this session, instead of every session Claude Code has registered.
    #[arg(long, value_parser = parse_session)]
    pub session: Option<SessionId>,
    /// List every session, not just the faults.
    #[arg(long)]
    pub all: bool,
}

#[derive(Args, Debug)]
pub struct ReadArgs {
    /// Maximum events per topic to return (bridge default if omitted).
    #[arg(long)]
    pub limit: Option<u32>,
}

#[derive(Args, Debug)]
pub struct WatchArgs {
    #[command(subcommand)]
    pub target: WatchTargetCmd,
}

#[derive(Subcommand, Debug)]
pub enum WatchTargetCmd {
    /// Watch a GitHub pull request.
    GithubPr(GithubPrWatchArgs),
    /// Watch a stub publisher (a built-in test adapter). Publishes a synthetic
    /// event on an interval to prove the whole path end to end.
    Stub(StubWatchArgs),
    /// Watch a Slack channel: wakes on each new top-level message. Thread replies
    /// do not wake a channel watch; watch the thread for those.
    SlackChannel(SlackChannelWatchArgs),
    /// Watch a Slack thread: wakes on each new reply in it.
    SlackThread(SlackThreadWatchArgs),
    /// Watch a GitHub user's review requests: wakes when an open PR newly asks
    /// them for a review, directly or through a team they are on. Requests that
    /// were already pending when the watch started do not wake.
    GithubReviewRequests(ReviewRequestsWatchArgs),
    /// Watch the Slack app's bot: wakes within seconds when someone @mentions it
    /// in a conversation it is in (thread replies included) or sends it a DM.
    /// Needs the app-level token in the Keychain (design/04).
    SlackBot(SlackBotWatchArgs),
}

#[derive(Args, Debug)]
pub struct SlackBotWatchArgs {
    #[command(flatten)]
    pub skip: SlackSkipArgs,
}

#[derive(Args, Debug)]
pub struct ReviewRequestsWatchArgs {
    /// The GitHub login whose review requests to watch (`gh api user --jq .login`
    /// prints yours). `@me` is not accepted.
    #[arg(value_parser = parse_github_login)]
    pub login: GithubLogin,
    /// Poll interval in seconds. Each poll is one GitHub search request, and
    /// search allows 30 a minute for the whole `gh` login.
    #[arg(long, default_value_t = 60)]
    pub interval: u64,
    /// Wake only for PRs in this repo (`owner/repo`). Repeat for more repos; any
    /// of them counts. Without it, every repo counts. GitHub ignores a repo that
    /// does not exist, so a misspelt one is silently never matched.
    #[arg(long = "repo", value_name = "OWNER/REPO", value_parser = parse_github_repo)]
    pub repos: Vec<GithubRepo>,
    /// Wake only when the PR asks for the login by name, not only through a team
    /// it is on. A PR asking both ways still wakes (seen on closed PRs only).
    #[arg(long)]
    pub direct_only: bool,
}

impl ReviewRequestsWatchArgs {
    /// The whole filter set (ADR-0037): a re-watch without the flags clears them.
    fn filters(&self) -> ReviewRequestFilters {
        let route = if self.direct_only {
            RequestRoute::Direct
        } else {
            RequestRoute::DirectOrTeam
        };
        ReviewRequestFilters::new(self.repos.iter().cloned(), route)
    }
}

#[derive(Args, Debug)]
pub struct SlackChannelWatchArgs {
    /// The channel: its id (`C0C83CXLUL8`, not its name) or a Slack link to it.
    pub channel: String,
    /// Poll interval in seconds.
    #[arg(long, default_value_t = 60)]
    pub interval: u64,
    #[command(flatten)]
    pub skip: SlackSkipArgs,
}

#[derive(Args, Debug)]
pub struct SlackThreadWatchArgs {
    /// The thread: `<channel-id>/<parent-ts>`, or a Slack link to any message in it.
    pub thread: String,
    /// Poll interval in seconds.
    #[arg(long, default_value_t = 60)]
    pub interval: u64,
    #[command(flatten)]
    pub skip: SlackSkipArgs,
}

/// The filters every Slack watch kind takes (ADR-0029).
#[derive(Args, Debug)]
pub struct SlackSkipArgs {
    /// Do not wake for messages matching this filter: `key=value[,key=value]`, every
    /// condition must hold. Keys: `user=<U…>`, `app=<A…>`. Repeat for more filters.
    /// E.g. `--skip user=<USER_ID>,app=<APP_ID>` skips that user's posts made through
    /// that app (an agent posting as them) but not what they type. The set replaces
    /// the watch's filters: a re-watch without `--skip` clears them.
    #[arg(long = "skip", value_name = "FILTER", value_parser = parse_slack_filter)]
    pub filters: Vec<SlackFilter>,
}

impl SlackSkipArgs {
    fn into_filters(self) -> SlackFilters {
        SlackFilters::new(self.filters)
    }
}

#[derive(Args, Debug)]
pub struct GithubPrWatchArgs {
    /// PR reference: `owner/repo#number`.
    pub spec: String,
    /// Poll interval in seconds (the supervised adapter's poll cadence).
    #[arg(long, default_value_t = 60)]
    pub interval: u64,
    /// Also wake this session when the PR's head commit moves: new commits or a
    /// force-push (ADR-0036). For a reviewer; the author already knows. Affects
    /// only this session, and a re-watch without it turns push wakes off again.
    #[arg(long)]
    pub push: bool,
}

#[derive(Args, Debug)]
pub struct StubWatchArgs {
    /// Stub label; the topic is `stub.<label>`.
    pub label: String,
    /// Interval between synthetic publishes, in milliseconds.
    #[arg(long, default_value_t = 1000)]
    pub interval_ms: u64,
    /// How many events to publish; `0` (the default) means publish forever.
    #[arg(long, default_value_t = 0)]
    pub count: u64,
}

#[derive(Args, Debug)]
pub struct UnwatchArgs {
    #[command(subcommand)]
    pub target: UnwatchTargetCmd,
}

#[derive(Subcommand, Debug)]
pub enum UnwatchTargetCmd {
    /// Stop watching a GitHub pull request.
    GithubPr(GithubPrUnwatchArgs),
    /// Stop watching a stub publisher.
    Stub(StubUnwatchArgs),
    /// Stop watching a Slack channel.
    SlackChannel(SlackChannelUnwatchArgs),
    /// Stop watching a Slack thread.
    SlackThread(SlackThreadUnwatchArgs),
    /// Stop watching a GitHub user's review requests.
    GithubReviewRequests(ReviewRequestsUnwatchArgs),
    /// Stop watching the Slack bot.
    SlackBot,
}

#[derive(Args, Debug)]
pub struct ReviewRequestsUnwatchArgs {
    /// The login, as given to `watch github-review-requests`.
    #[arg(value_parser = parse_github_login)]
    pub login: GithubLogin,
}

#[derive(Args, Debug)]
pub struct SlackChannelUnwatchArgs {
    /// The channel, as given to `watch slack-channel`.
    pub channel: String,
}

#[derive(Args, Debug)]
pub struct SlackThreadUnwatchArgs {
    /// The thread, as given to `watch slack-thread`.
    pub thread: String,
}

#[derive(Args, Debug)]
pub struct GithubPrUnwatchArgs {
    /// PR reference: `owner/repo#number`.
    pub spec: String,
}

#[derive(Args, Debug)]
pub struct StubUnwatchArgs {
    /// Stub label previously passed to `watch stub`.
    pub label: String,
}

/// Run an async command (everything except `wait`). Returns the process exit code on
/// success — [`ExitCode::SUCCESS`] for almost everything, but `publish` has a REFUSED
/// outcome that is neither success nor failure and gets [`PUBLISH_REFUSED_EXIT`]. The
/// caller maps `Err` to a plain non-zero exit.
pub async fn run(format: OutputFormat, command: Command) -> anyhow::Result<ExitCode> {
    match command {
        Command::Serve => run_serve().await,
        Command::Publish(args) => run_publish(format, args).await,
        Command::Subscribe(args) => run_subscribe(format, args).await,
        Command::Unsubscribe(args) => run_unsubscribe(format, args).await,
        Command::Read(args) => run_read(format, args).await,
        Command::Watch(args) => run_watch(format, args).await,
        Command::Unwatch(args) => run_unwatch(format, args).await,
        Command::Status => run_status(format).await,
        Command::Send(args) => run_send(format, args).await,
        Command::Agents => run_agents(format).await,
        Command::Topics(args) => run_topics(format, args).await,
        Command::History(args) => run_history(format, args).await,
        Command::Doctor(args) => run_doctor(format, args).await,
        Command::Harness(args) => run_harness(format, args).await,
    }
}

async fn run_serve() -> anyhow::Result<ExitCode> {
    let config = StorageConfig::from_env().context("resolving storage path for serve")?;
    serve::run(config).await?;
    Ok(ExitCode::SUCCESS)
}

/// `publish`: append an event to a topic, waking every subscriber to it.
///
/// One rule, no caller-aware behaviour (ADR-0018): the publish does not resolve a
/// session, so it cannot be refused, gagged, or filtered by who ran it.
async fn run_publish(format: OutputFormat, args: PublishArgs) -> anyhow::Result<ExitCode> {
    let topic = parse_topic(&args.topic)?;
    let body: serde_json::Value =
        serde_json::from_str(&args.body).context("--body must be valid JSON")?;
    request(
        format,
        Request::Publish {
            topic,
            adapter: AdapterId(args.adapter),
            body,
            subject: args.subject.parse()?,
        },
    )
    .await
}

async fn run_subscribe(format: OutputFormat, args: TopicArgs) -> anyhow::Result<ExitCode> {
    let topic = parse_topic(&args.topic)?;
    request(
        format,
        Request::Subscribe {
            session: resolve_wakeable_session_or_fail(format).await?,
            topic,
            // An explicit `mailbox subscribe` from a live turn: unguarded, and it
            // clears any tombstone (proof-of-life, ADR-0007). Only the automatic
            // inbox re-registration below takes the guarded AutoInbox path.
            kind: SubscribeKind::Explicit,
        },
    )
    .await
}

async fn run_unsubscribe(format: OutputFormat, args: TopicArgs) -> anyhow::Result<ExitCode> {
    let topic = parse_topic(&args.topic)?;
    request(
        format,
        Request::Unsubscribe {
            session: resolve_session_or_fail(format)?,
            topic,
        },
    )
    .await
}

async fn run_read(format: OutputFormat, args: ReadArgs) -> anyhow::Result<ExitCode> {
    request(
        format,
        Request::Read {
            session: resolve_session_or_fail(format)?,
            limit: args.limit,
        },
    )
    .await
}

/// `history`: look back through the durable log, consuming nothing (ADR-0032).
///
/// **The session is optional** (see [`resolve_session_optional`]), and it is used
/// when present: it scopes the default view to the caller's own subscribed topics
/// and it is whose read-state each entry reports. A human with `--topic` needs
/// neither, and refusing them would refuse the workflow of looking at what an
/// agent was told.
///
/// The one unanswerable combination — no session AND no topic — is refused by
/// `HistoryScope::from_parts` on the daemon side rather than here, so every client
/// of the socket gets the same answer and not just this one.
async fn run_history(format: OutputFormat, args: HistoryArgs) -> anyhow::Result<ExitCode> {
    let topic = args.topic.as_deref().map(parse_topic).transpose()?;
    let session = resolve_session_optional_or_fail(format)?;
    // The daemon's refusal is deliberately client-neutral — other socket clients
    // have no `--topic` flag — so the remedy is attached here, the one client that
    // knows what its flag is called. The rule itself still lives daemon-side.
    let unscoped = topic.is_none() && session.is_none();
    let outcome = request(
        format,
        Request::History {
            session,
            topic,
            // Milliseconds on the wire, and the DURATION rather than a cutoff: the
            // daemon stamped these events, so the daemon subtracts from its own
            // clock (see `Request::History`).
            // `try_from`, never `as`: the parser already bounds this, and a checked
            // crossing between the two integer worlds is how the rest of the crate
            // spells one (`clock::now_millis`, `sqlite_to_offset`). A silent wrap
            // here would shrink a huge window into a tiny one.
            within_ms: args
                .since
                .map(|since| u64::try_from(since.as_millis()).unwrap_or(u64::MAX)),
            limit: args.limit,
        },
    )
    .await;
    if unscoped {
        outcome.context("pass --topic <topic>, or run this from a Claude Code or Codex session")
    } else {
        outcome
    }
}

/// `send`: message a peer agent. The body the bridge publishes is
/// `{"from": "<sender>", ...}` — see [`mailbox::agents`] for the convention and
/// for why an unregistered target is a hard error rather than a silent publish.
///
/// **The session is optional here** (see [`resolve_session_optional`]). `send`'s job
/// is to deliver; `from` is only the reply address stamped on the way. A human in an
/// ordinary terminal has no session id and so no address to be replied to — and a
/// human poking an agent is a workflow this bridge exists to support, so the message
/// goes with no `from` and the sender is told that on stderr.
async fn run_send(format: OutputFormat, args: SendArgs) -> anyhow::Result<ExitCode> {
    let from = resolve_session_optional_or_fail(format)?;
    let to = parse_send_target(&args.target)?;
    let body = send_body(args.text, args.body)?;
    if from.is_none() {
        // stderr in BOTH modes: `--json` stdout is a machine contract, and in human
        // mode this is a caveat about the send, not its result.
        eprintln!(
            "note: no session id in the environment, so this message carries no `from` and \
             {} cannot reply to it. That is normal when a human pokes an agent from a \
             terminal — say who you are in the text if you want an answer.",
            to.as_str()
        );
    }
    request(
        format,
        Request::Send {
            from,
            to,
            body,
            subject: args.subject.parse()?,
        },
    )
    .await
}

/// Build the message body from the mutually-exclusive `--text` / `--body` flags.
/// `--body` must be a JSON **object**: the bridge stamps `from` into it, and there
/// is nowhere to stamp it on a bare scalar or array.
fn send_body(
    text: Option<String>,
    body: Option<String>,
) -> anyhow::Result<serde_json::Map<String, serde_json::Value>> {
    match (text, body) {
        (Some(text), _) => {
            let mut map = serde_json::Map::new();
            map.insert("text".to_string(), serde_json::Value::String(text));
            Ok(map)
        }
        (None, Some(raw)) => {
            let value: serde_json::Value =
                serde_json::from_str(&raw).context("--body must be valid JSON")?;
            match value {
                serde_json::Value::Object(map) => Ok(map),
                _ => anyhow::bail!(
                    "--body must be a JSON object (e.g. '{{\"text\":\"hi\"}}'), so the bridge can \
                     stamp the sender's id into it"
                ),
            }
        }
        // A bare poke. From a peer it still carries the `from` stamp; from a human it
        // carries nothing at all, which is a legitimate "go look" nudge.
        (None, None) => Ok(serde_json::Map::new()),
    }
}

/// Resolve a `send` target — a bare session id, or a full `agent.<id>` topic —
/// into the [`SessionId`] the request addresses.
///
/// The three cases are kept apart rather than guessed at: a topic in the `agent.`
/// namespace with a bad session segment is an ERROR (the user meant an inbox and
/// got it wrong), while a string that is not in that namespace at all is treated
/// as the bare session id it looks like.
fn parse_send_target(raw: &str) -> anyhow::Result<SessionId> {
    let topic = Topic::parse(raw).with_context(|| format!("invalid send target {raw:?}"))?;
    match topic.as_agent_inbox() {
        Ok(session) => Ok(session),
        Err(mailbox_protocol::TopicError::NotAgentInbox) => {
            let session = SessionId::new(raw);
            // Validate through the same grammar the daemon will use, so a target
            // that could never form an inbox fails locally with a clear message.
            inbox_topic(&session)
                .with_context(|| format!("{raw:?} cannot be used as an agent address"))?;
            Ok(session)
        }
        Err(err) => Err(anyhow::Error::new(err))
            .with_context(|| format!("invalid agent inbox topic {raw:?}")),
    }
}

/// `agents`: who has a registered inbox, i.e. who can be `send` to.
///
/// **The session is optional here** (see [`resolve_session_optional`]). The caller's
/// only effect on this listing is which row is marked `<- you`; with no session,
/// every agent is still listed and no row is marked. Refusing to answer "who exists"
/// to a human at a terminal would be refusing the question, not protecting anything.
async fn run_agents(format: OutputFormat) -> anyhow::Result<ExitCode> {
    request(
        format,
        Request::Agents {
            session: resolve_session_optional_or_fail(format)?,
        },
    )
    .await
}

async fn run_topics(format: OutputFormat, args: TopicsArgs) -> anyhow::Result<ExitCode> {
    request(
        format,
        Request::Topics {
            prefix: args.prefix,
        },
    )
    .await
}

async fn run_watch(format: OutputFormat, args: WatchArgs) -> anyhow::Result<ExitCode> {
    let req = match args.target {
        WatchTargetCmd::GithubPr(gh) => Request::Watch {
            session: resolve_wakeable_session_or_fail(format).await?,
            target: parse_pr_spec(&gh.spec)?,
            interval_secs: gh.interval,
            pushes: if gh.push {
                PushWakes::Wake
            } else {
                PushWakes::Ignore
            },
        },
        WatchTargetCmd::Stub(stub) => Request::WatchStub {
            session: resolve_wakeable_session_or_fail(format).await?,
            // Validate the label at the edge (same as the daemon) so a bad label
            // is a clean local error, not a round-trip.
            label: parse_stub_label(&stub.label)?,
            interval_ms: stub.interval_ms,
            count: stub.count,
        },
        WatchTargetCmd::SlackChannel(args) => Request::WatchSlack {
            session: resolve_wakeable_session_or_fail(format).await?,
            target: parse_slack_channel(&args.channel)?,
            interval_secs: args.interval,
            skip: args.skip.into_filters(),
        },
        WatchTargetCmd::SlackThread(args) => Request::WatchSlack {
            session: resolve_wakeable_session_or_fail(format).await?,
            target: parse_slack_thread(&args.thread)?,
            interval_secs: args.interval,
            skip: args.skip.into_filters(),
        },
        WatchTargetCmd::SlackBot(args) => Request::WatchSlackBot {
            session: resolve_wakeable_session_or_fail(format).await?,
            skip: args.skip.into_filters(),
        },
        WatchTargetCmd::GithubReviewRequests(args) => Request::WatchReviewRequests {
            session: resolve_wakeable_session_or_fail(format).await?,
            filters: args.filters(),
            login: args.login,
            interval_secs: args.interval,
        },
    };
    request(format, req).await
}

async fn run_unwatch(format: OutputFormat, args: UnwatchArgs) -> anyhow::Result<ExitCode> {
    let req = match args.target {
        UnwatchTargetCmd::GithubPr(gh) => Request::Unwatch {
            session: resolve_session_or_fail(format)?,
            target: parse_pr_spec(&gh.spec)?,
        },
        UnwatchTargetCmd::Stub(stub) => Request::UnwatchStub {
            session: resolve_session_or_fail(format)?,
            label: parse_stub_label(&stub.label)?,
        },
        UnwatchTargetCmd::SlackChannel(args) => Request::UnwatchSlack {
            session: resolve_session_or_fail(format)?,
            target: parse_slack_channel(&args.channel)?,
        },
        UnwatchTargetCmd::SlackThread(args) => Request::UnwatchSlack {
            session: resolve_session_or_fail(format)?,
            target: parse_slack_thread(&args.thread)?,
        },
        UnwatchTargetCmd::GithubReviewRequests(args) => Request::UnwatchReviewRequests {
            session: resolve_session_or_fail(format)?,
            login: args.login,
        },
        UnwatchTargetCmd::SlackBot => Request::UnwatchSlackBot {
            session: resolve_session_or_fail(format)?,
        },
    };
    request(format, req).await
}

/// `status`: the bridge's watch table, plus this session's identity and state when a
/// session ran the command.
///
/// **The session is OPTIONAL.** The watch table is bridge-global, so a
/// caller with no `$CLAUDE_CODE_SESSION_ID` — a human at a terminal — still gets the
/// answer to "what is this bridge doing?" instead of an error telling them to invent an
/// identity they do not have. The session half is then ABSENT rather than blanked: a
/// `subscription_count` of 0 would answer "how many topics am I on?" for a caller who
/// is nobody.
///
/// **The identity half never depends on the bridge.** A session's id, its inbox topic
/// and its wake verdict are derivable locally, so when the daemon is down `status`
/// still answers "who am I, what is my address, and can anything wake me" — and says
/// plainly that the rest (watches, subscriptions, unread counts) is unknown because the
/// bridge is unreachable. That is what the separate `whoami` command used to be for; it
/// was otherwise a strict subset of this output, so it is gone.
///
/// It still exits NON-ZERO when the bridge is down (ADR-0004: socket clients fail
/// loud). The degradation is in what it can tell you, not in whether it admits the
/// failure — most of what `status` reports is genuinely missing, and exiting 0 would
/// report "fine" for a command whose primary content is absent.
async fn run_status(format: OutputFormat) -> anyhow::Result<ExitCode> {
    let session = resolve_session_optional_or_fail(format)?;
    let request = Request::Status {
        session: session.clone(),
    };
    let config = StorageConfig::from_env().context("resolving storage path")?;

    let response = match client::send(&config.socket_path(), &request).await {
        Ok(response) => response,
        Err(err) => {
            return Err(status_without_bridge(
                format,
                session.as_ref(),
                &err.to_string(),
            ));
        }
    };

    if let Response::Error { message } = &response {
        return Err(fail(format, message));
    }
    let report = expect_status(&response).map_err(|message| fail(format, message))?;

    // Read ONCE, here, and handed to whichever renderer runs: the two output formats of
    // one command must not source the same fact from two places.
    //
    // Keyed on the session WE resolved, not the one the daemon echoed: `wake_line`'s
    // reasoning ("`Gone` cannot be the caller — it is running this command") is only
    // sound for the caller's own id, and the bridge-down path keys it the same way.
    // `None` when nobody ran this as a session: there is then no "me" to wake, and a
    // verdict about nobody is not one of the answers `WakeVerdict` can honestly give.
    let wake = match &session {
        Some(session) => Some(wake_verdict(&config, session, CHECK_WAKE_TIMEOUT).await),
        None => None,
    };

    if format.is_json() {
        println!(
            "{}",
            serde_json::to_string(&StatusJson {
                response: &response,
                wake,
            })?
        );
    } else {
        render_status(report, wake);
    }
    Ok(ExitCode::SUCCESS)
}

/// Narrow the daemon's reply to the status snapshot `status` asked for.
///
/// The wake verdict may only ever be attached to a status snapshot: `StatusJson`
/// flattens whatever it is given, so some other reply would emit a document carrying
/// both `"result": "topics"` and a `wake` key — which a status line reads as a status.
///
/// Pure, and returning the message rather than printing it, so the mismatch branch can
/// be exercised without a daemon; the caller routes it through [`fail`] to keep the
/// `--json` typed-error contract.
fn expect_status(response: &Response) -> Result<&StatusReport, &'static str> {
    match response {
        Response::Status(report) => Ok(report),
        _ => Err("the bridge answered `status` with a different kind of reply"),
    }
}

/// `status`'s `--json` document: the daemon's typed reply with the locally-derived
/// `wake` verdict added.
///
/// Flattened onto the reply so every existing key keeps its exact place and its exact
/// name. A Claude Code **status line** reads this object on every prompt (that is what
/// `subscription_count` exists for), so nesting or renaming a key breaks a consumer
/// silently — `wake` is purely additive.
#[derive(serde::Serialize)]
struct StatusJson<'a> {
    #[serde(flatten)]
    response: &'a Response,
    /// Serialised as its label by [`WakeVerdict`] itself, so the word in the JSON is a
    /// consequence of the verdict rather than of each emission site remembering to ask
    /// for it.
    ///
    /// **Omitted entirely when no session ran the command**, because `wake` answers
    /// "can anything wake *me*?" and there is then no me. Emitting `unknown` instead
    /// would be a specific false claim — that the session registry could not be read —
    /// and every other label would be a verdict about a session nobody named. A status
    /// line always runs inside a session, so it always sees the key.
    #[serde(skip_serializing_if = "Option::is_none")]
    wake: Option<WakeVerdict>,
}

/// The human `wake:` line: the verdict, and what to do about it when there is anything
/// to do.
///
/// Matched exhaustively rather than driven by a lookup, so a new verdict breaks
/// compilation here — this is the line an idle agent reads to decide whether it can
/// trust being woken, and the wrong word sends it back to polling.
fn wake_line(wake: WakeVerdict) -> String {
    let label = wake.label();
    match wake {
        WakeVerdict::Known(Reachability::Reachable) => label.to_string(),
        WakeVerdict::Known(Reachability::Fault(fault)) => format!("{label} — {}", fault.remedy()),
        // Not a fault and not alarming: a harness we do not support looks exactly
        // like this, and so does a Claude Code too old to register itself.
        WakeVerdict::Known(Reachability::Unregistered) => {
            format!("{label} — Claude Code has no record of this session")
        }
        // Unreachable for the caller, which is the process running this command. Said
        // plainly rather than asserted away: a wrong panic here would be worse than a
        // surprising line.
        WakeVerdict::Known(Reachability::Gone) => {
            format!("{label} — no live process for this session")
        }
        WakeVerdict::Unknown => format!(
            "{label} — could not read this session's state, or could not ask the bridge \
             about it, which is not evidence either way"
        ),
    }
}

/// Everything `status` can derive about its caller WITHOUT the bridge: who they are,
/// whether anything can wake them, and the address peers would use.
///
/// One value rather than three parallel `Option`s, so the "all present or all absent"
/// rule is the type's rather than a comment's — and `wake` is a plain [`WakeVerdict`]
/// inside it, which is what makes `"wake": null` unrepresentable on the wire.
#[derive(serde::Serialize)]
struct LocalIdentity<'a> {
    session: &'a str,
    /// Read locally, so it survives the daemon being the dead thing. A session nothing
    /// can wake must be told so exactly then — that is when it is most likely to be
    /// waiting on mail nobody will announce.
    wake: WakeVerdict,
    /// `null` keeps its existing meaning here: a session whose id cannot form an inbox
    /// topic, and which is therefore not addressable at all.
    inbox_topic: Option<&'a str>,
}

impl<'a> LocalIdentity<'a> {
    fn of(session: &'a SessionId, inbox: Option<&'a Topic>) -> Self {
        LocalIdentity {
            session: session.as_str(),
            wake: mailbox::doctor::wake_verdict(session),
            inbox_topic: inbox.map(Topic::as_str),
        }
    }
}

/// The bridge-down `status` document: the `result: "error"` shape a `--json` consumer
/// already expects, with the identity keys added when there is an identity.
///
/// Derived rather than hand-assembled, and flattened by the same mechanism
/// [`StatusReport`] uses, so "the session keys appear iff there is a session" is one
/// rule expressed one way in both documents instead of two that can drift.
#[derive(serde::Serialize)]
struct StatusWithoutBridgeJson<'a> {
    result: &'static str,
    message: &'a str,
    bridge: &'static str,
    #[serde(flatten)]
    identity: Option<LocalIdentity<'a>>,
}

/// Render the bridge-down `status`: the identity fields that are always knowable, and
/// an explicit statement that the bridge could not be reached.
///
/// In JSON mode this is ONE object carrying both — the `result: "error"` shape a
/// `--json` consumer already expects, with the identity keys added — rather than an
/// identity object followed by an error object, which would make stdout two documents.
fn status_without_bridge(
    format: OutputFormat,
    session: Option<&SessionId>,
    message: &str,
) -> anyhow::Error {
    let inbox = session.and_then(|session| inbox_topic(session).ok());
    let identity = session.map(|session| LocalIdentity::of(session, inbox.as_ref()));
    if format.is_json() {
        let document = StatusWithoutBridgeJson {
            result: "error",
            message,
            bridge: "unreachable",
            identity,
        };
        match serde_json::to_string(&document) {
            Ok(json) => println!("{json}"),
            // A struct of strings and a one-word verdict; unreachable in practice. Said
            // on stderr rather than panicked on or swallowed: the bridge failure below
            // is the error worth returning, and stdout must not carry half a document.
            Err(err) => eprintln!("could not render the status error as JSON: {err}"),
        }
    } else {
        match &identity {
            Some(identity) => {
                println!("session: {}", identity.session);
                println!("wake: {}", wake_line(identity.wake));
                match identity.inbox_topic {
                    Some(topic) => println!("inbox topic: {topic}"),
                    None => {
                        println!("inbox topic: none (this session id cannot form an inbox topic)");
                    }
                }
            }
            // No session, so none of the three lines has a subject. The one line that
            // replaces them says which they were and why they are missing.
            None => println!("{NO_SESSION_LINE}"),
        }
        println!(
            "bridge: UNREACHABLE — watches, subscriptions and unread counts are unknown \
             (start it with `mailbox serve`)"
        );
    }
    // Named so stderr says which status failed. With no session there is no "whose" to
    // name, and inventing one would put a session id in a log line nobody set.
    let context = match session {
        Some(session) => format!("status for {}", session.as_str()),
        None => "status (no session)".to_string(),
    };
    anyhow::anyhow!("{message}").context(context)
}

/// Send one request to the daemon and render the reply.
///
/// Three outcomes, kept distinct so an agent (and a human) can tell them apart:
/// - success → render the typed response (JSON or human text) to stdout;
/// - a serviced request that failed ([`Response::Error`]) → render the message;
/// - the bridge is down / unreachable ([`client::ClientError`]) → the actionable
///   "start it with `mailbox serve`" error, tagged with the op/session it was
///   trying to run (F13). Both failure paths exit non-zero.
async fn request(format: OutputFormat, request: Request) -> anyhow::Result<ExitCode> {
    let config = StorageConfig::from_env().context("resolving storage path")?;
    let socket = config.socket_path();

    let response = match client::send(&socket, &request).await {
        Ok(response) => response,
        // `ClientError::BridgeDown`'s Display is already actionable; add the op +
        // session so stderr names what was being attempted.
        Err(err) => {
            return Err(fail(format, &err.to_string()).context(request_context(&request)));
        }
    };

    if let Response::Error { message } = &response {
        return Err(fail(format, message));
    }
    if let Some(message) = unapplied_filters(&request, &response) {
        return Err(fail(format, &message));
    }
    if let Some(message) = unapplied_push(&request, &response) {
        return Err(fail(format, &message));
    }

    if format.is_json() {
        // The typed response is already the machine-readable contract.
        println!("{}", serde_json::to_string(&response)?);
    } else {
        render_human(&response);
    }
    Ok(ExitCode::SUCCESS)
}

/// Why a watch reply does not confirm the filters asked for, if it does not.
///
/// A daemon built before filters (ADR-0029, ADR-0037) decodes the request
/// without complaint and records the watch unfiltered, because serde ignores an
/// unknown field. Reporting success then would leave the agent believing it will
/// not be woken by things that will wake it. The daemon echoes what it recorded,
/// and an old one echoes nothing.
fn unapplied_filters(request: &Request, response: &Response) -> Option<String> {
    let Response::Watched {
        topic,
        skip,
        filters,
        ..
    } = response
    else {
        return None;
    };
    // An old daemon replying to a request with no filters did what was asked.
    let flags = match request {
        Request::WatchSlack { skip: asked, .. } | Request::WatchSlackBot { skip: asked, .. }
            if !asked.is_empty() && skip.as_ref() != Some(asked) =>
        {
            "--skip"
        }
        Request::WatchReviewRequests { filters: asked, .. }
            if !asked.is_empty() && filters.as_ref() != Some(asked) =>
        {
            "--repo/--direct-only"
        }
        _ => return None,
    };
    Some(format!(
        "the running daemon recorded {} WITHOUT the {flags} filters: it predates them. \
         Restart `mailbox serve` with this version, then watch again",
        topic.as_str()
    ))
}

/// Why a watch reply does not confirm the push wakes asked for, if it does not.
///
/// The same trap as [`unapplied_filters`]: a daemon built before push topics
/// (ADR-0036) ignores the unknown `pushes` field, records the watch, and replies
/// with no `push_topic`. The agent would then wait for a push wake that never
/// comes.
fn unapplied_push(request: &Request, response: &Response) -> Option<String> {
    let Request::Watch {
        pushes: PushWakes::Wake,
        ..
    } = request
    else {
        return None;
    };
    let Response::Watched {
        topic, push_topic, ..
    } = response
    else {
        return None;
    };
    push_topic.is_none().then(|| {
        format!(
            "the running daemon recorded {} WITHOUT --push: it predates push wakes. \
             Restart `mailbox serve` with this version, then watch again",
            topic.as_str()
        )
    })
}

/// Build the edge error. In JSON mode it first prints the TYPED
/// [`Response::Error`] to stdout (so `--json` consumers always get JSON even on
/// failure, and its shape can't drift from the enum's serde). `main` additionally
/// prints the message to stderr, so human-mode stdout stays empty.
fn fail(format: OutputFormat, message: &str) -> anyhow::Error {
    if format.is_json()
        && let Ok(json) = serde_json::to_string(&Response::error(message))
    {
        println!("{json}");
    }
    anyhow::anyhow!("{message}")
}

/// Resolve the session for a session-scoped command, routing a failure through
/// [`fail`] so `--json` mode still emits a typed [`Response::Error`] on stdout —
/// the same contract every serviced failure honours. Without this, a missing
/// session (no `--session`, no env) failed *before* any `fail`/`request` call, so
/// `mailbox --json <cmd>` printed nothing on stdout and only a plain-text stderr
/// line. Exits non-zero (via the returned `Err` → `ExitCode::FAILURE`), never
/// exit 2 — a resolution failure is an error, not a wake.
fn resolve_session_or_fail(format: OutputFormat) -> anyhow::Result<SessionId> {
    resolve_session().map_err(|err| fail(format, &format!("{err:#}")))
}

/// [`resolve_session_optional`] under the same `--json` contract.
fn resolve_session_optional_or_fail(format: OutputFormat) -> anyhow::Result<Option<SessionId>> {
    resolve_session_optional().map_err(|err| fail(format, &err.to_string()))
}

/// Resolve the calling session AND refuse if nothing could ever wake it (ADR-0021).
///
/// # Why this refuses rather than warning
///
/// `subscribe` and `watch` mean one thing: *tell me when this changes*. An agent that
/// runs one and then goes idle is making a promise to itself that the bridge cannot
/// keep if Claude Code bound it no inbox socket — it will sit there forever, and the
/// mail it is waiting for will pile up unread with nothing to announce it.
///
/// That is precisely the silent deafness this project has spent eighteen ADRs chasing,
/// and the one moment it can be caught is HERE: the agent is awake, it is asking to be
/// woken, and it can still be told that it cannot be. A warning on stderr would be
/// read by nobody in an unattended session. So the request fails, loudly, with the
/// remedy attached.
///
/// The mail itself is unaffected either way — `publish` and `read` do not go through
/// here, so a session that cannot be woken can still be sent to and can still read.
///
/// # One definition of "wakeable", matched exhaustively
///
/// The verdict comes from [`wake_verdict`], as `status`'s does, and its answer is the
/// one `doctor` reports. This used to be a hand-rolled `if`-chain here with a subtly
/// different state space, which meant a change to one did not reach the other and the
/// compiler could not say so. Now a new [`Reachability`] variant breaks compilation in
/// every place that decides something.
async fn resolve_wakeable_session_or_fail(format: OutputFormat) -> anyhow::Result<SessionId> {
    let session = resolve_session_or_fail(format)?;
    let config = StorageConfig::from_env().context("resolving storage path")?;

    let cannot = match wake_verdict(&config, &session, CHECK_WAKE_TIMEOUT).await {
        // State we cannot read is not evidence of anything, so it must not produce a
        // refusal. `Unregistered` may be a harness we do not support.
        WakeVerdict::Unknown
        | WakeVerdict::Known(Reachability::Reachable | Reachability::Unregistered) => {
            return Ok(session);
        }
        WakeVerdict::Known(Reachability::Fault(fault)) => fault.remedy(),
        WakeVerdict::Known(Reachability::Gone) => match session.harness() {
            // It is running this command, so it is the registry that is wrong.
            Harness::ClaudeCode => return Ok(session),
            Harness::Codex(_) => {
                "No running Codex process has this thread open, and the bridge wakes only a \
                 thread that is open."
            }
        },
    };
    Err(fail(
        format,
        &format!(
            "nothing can wake {} — subscribing would leave you waiting on mail you would \
             never be told about.\n{cannot}",
            session.as_str(),
        ),
    ))
}

/// How long a command waits, in all, for the daemon to say what it can wake. `doctor` asks
/// too, and it has to answer when the daemon is the thing that is stuck.
const CHECK_WAKE_TIMEOUT: Duration = Duration::from_secs(2);

/// Whether `session` can be woken. For a Codex session the daemon is asked too, because
/// it is the daemon's environment that decides (ADR-0038). It gets `patience` to answer.
async fn wake_verdict(
    config: &StorageConfig,
    session: &SessionId,
    patience: Duration,
) -> WakeVerdict {
    let daemon = match session.harness() {
        Harness::ClaudeCode => DaemonVerdict::NoAnswer,
        Harness::Codex(_) => ask_daemon_to_wake(config, session, patience).await,
    };
    mailbox::doctor::wake_verdict_given(session, daemon)
}

async fn ask_daemon_to_wake(
    config: &StorageConfig,
    session: &SessionId,
    patience: Duration,
) -> DaemonVerdict {
    let request = Request::CheckWake {
        session: session.clone(),
    };
    let socket = config.socket_path();
    match tokio::time::timeout(patience, client::send(&socket, &request)).await {
        Ok(Ok(Response::WakeChecked {
            verdict,
            codex_home,
        })) => DaemonVerdict::Answered {
            verdict,
            home: DaemonHome::of(codex_home.as_deref()),
        },
        // How a daemon answers a request it has never heard of.
        Ok(Ok(Response::Error { .. })) => DaemonVerdict::PredatesCodex,
        // A newer daemon may have an answer we do not know.
        Ok(Ok(_)) | Ok(Err(ClientError::Protocol(_))) => {
            warn!("did not understand the bridge's answer to whether it can wake this session");
            DaemonVerdict::NoAnswer
        }
        Ok(Err(error)) => {
            debug!(%error, "could not ask the bridge whether it can wake this session");
            DaemonVerdict::NoAnswer
        }
        Err(_elapsed) => {
            warn!(
                ?patience,
                "the bridge did not say in time whether it can wake this session"
            );
            DaemonVerdict::NoAnswer
        }
    }
}

/// A short "what was being attempted" label for a failed request, for the stderr
/// context chain (the only thing the user sees when the bridge is down).
fn request_context(request: &Request) -> String {
    match request {
        Request::Publish { topic, .. } => format!("publishing to {}", topic.as_str()),
        Request::Subscribe { session, topic, .. } => {
            format!("subscribing {} to {}", session.as_str(), topic.as_str())
        }
        Request::Unsubscribe { session, topic } => {
            format!("unsubscribing {} from {}", session.as_str(), topic.as_str())
        }
        Request::Read { session, .. } => format!("reading for {}", session.as_str()),
        Request::Watch {
            session, target, ..
        } => format!(
            "watching {}/{}#{} for {}",
            target.owner,
            target.repo,
            target.number,
            session.as_str()
        ),
        Request::Unwatch { session, target } => format!(
            "unwatching {}/{}#{} for {}",
            target.owner,
            target.repo,
            target.number,
            session.as_str()
        ),
        Request::WatchStub { session, label, .. } => {
            format!("watching stub {label} for {}", session.as_str())
        }
        Request::UnwatchStub { session, label } => {
            format!("unwatching stub {label} for {}", session.as_str())
        }
        Request::WatchSlack {
            session, target, ..
        } => format!("watching slack {} for {}", target.key(), session.as_str()),
        Request::UnwatchSlack { session, target } => {
            format!("unwatching slack {} for {}", target.key(), session.as_str())
        }
        Request::WatchSlackBot { session, .. } => {
            format!("watching the slack bot for {}", session.as_str())
        }
        Request::UnwatchSlackBot { session } => {
            format!("unwatching the slack bot for {}", session.as_str())
        }
        Request::WatchReviewRequests { session, login, .. } => format!(
            "watching review requests for {login} for {}",
            session.as_str()
        ),
        Request::UnwatchReviewRequests { session, login } => format!(
            "unwatching review requests for {login} for {}",
            session.as_str()
        ),
        // A status without a session is the bridge's half only, so it names no whose.
        Request::Status { session } => match session {
            Some(session) => format!("status for {}", session.as_str()),
            None => "status (no session)".to_string(),
        },
        // An unattributed send is a real case (a human at a terminal), so it says so
        // rather than printing an empty "sending from  to X".
        Request::Send { from, to, .. } => match from {
            Some(from) => format!("sending from {} to {}", from.as_str(), to.as_str()),
            None => format!("sending to {} (no sender session)", to.as_str()),
        },
        Request::Agents { .. } => "listing agents".to_string(),
        // Names the slice being read, not the caller: with no session this is still
        // a legitimate command, and "history for " would read as a bug.
        Request::History { topic, session, .. } => match (topic, session) {
            (Some(topic), _) => format!("reading history of {}", topic.as_str()),
            (None, Some(session)) => format!("reading history for {}", session.as_str()),
            (None, None) => "reading history (no session, no topic)".to_string(),
        },
        Request::Topics { prefix } => match prefix {
            Some(prefix) => format!("listing topics under {prefix:?}"),
            None => "listing topics".to_string(),
        },
        Request::EndSession { session } => format!("ending session {}", session.as_str()),
        Request::ResumeSession { session } => format!("resuming session {}", session.as_str()),
        Request::CheckWake { session } => format!("checking {} can be woken", session.as_str()),
    }
}

/// Render a successful response as human-readable text on stdout.
fn render_human(response: &Response) {
    match response {
        Response::Published { id, offset } => {
            println!("published event {} at offset {}", id.0, offset.0);
        }
        Response::Subscribed { topic, outcome } => {
            println!(
                "subscribed to {} ({})",
                topic.as_str(),
                describe_sub(outcome)
            );
        }
        Response::Unsubscribed { topic } => {
            println!("unsubscribed from {}", topic.as_str());
        }
        Response::Read { events } => {
            if events.is_empty() {
                println!("no unread events");
            } else {
                println!("{} unread event(s):", events.len());
                for event in events {
                    // The body is what `read` exists to surface, so showing it here
                    // is correct — this is the side of the boundary where bodies
                    // live (the wake wire only ever gets the subject).
                    println!(
                        "  [{}] offset={} id={} body={}",
                        event.topic.as_str(),
                        event.offset.0,
                        event.id.0,
                        event.body
                    );
                    // Under the body, indented: the subject is a label for the event
                    // above it, and it is the line the agent already saw on wake —
                    // repeating it here is what ties the two together.
                    if let Some(subject) = &event.subject {
                        match subject.link() {
                            Some(link) => println!("      {} — {link}", subject.text()),
                            None => println!("      {}", subject.text()),
                        }
                    }
                }
            }
        }
        Response::Watched {
            topic,
            interest,
            subscribe,
            skip,
            filters,
            push_topic,
        } => {
            let skipping = match (skip, filters) {
                (Some(skip), _) if !skip.is_empty() => format!(", skipping: {skip}"),
                (_, Some(filters)) if !filters.is_empty() => format!(", only: {filters}"),
                _ => String::new(),
            };
            let pushes = match push_topic {
                Some(push_topic) => format!(", pushes: {}", push_topic.as_str()),
                None => String::new(),
            };
            println!(
                "watching {} (interest={}, subscription: {}{skipping}{pushes})",
                topic.as_str(),
                interest,
                describe_sub(subscribe)
            );
        }
        Response::Unwatched { topic, outcome } => match outcome {
            UnwatchResultWire::Dropped { remaining_interest } => println!(
                "unwatched {} (remaining interest={})",
                topic.as_str(),
                remaining_interest
            ),
            UnwatchResultWire::NoSuchWatch => {
                println!(
                    "no watch existed for {}; unsubscribed anyway",
                    topic.as_str()
                );
            }
        },
        // `status` is rendered by `run_status`, which pairs this snapshot with the wake
        // verdict it read locally; nothing routes a status reply through this generic
        // renderer. So it prints the bridge's half and stays a pure formatter of what
        // it was handed, rather than inventing a verdict nobody looked up.
        Response::Status(report) => {
            render_session_line(report.session.as_ref());
            render_status_body(report);
        }
        Response::Sent {
            to,
            topic,
            id,
            offset,
        } => println!(
            "sent to {} on {} (event {} at offset {})",
            to.as_str(),
            topic.as_str(),
            id.0,
            offset.0
        ),
        Response::Agents { agents } => render_agents(agents),
        Response::Topics { topics } => render_topics(topics),
        Response::History { events } => render_history(events),
        Response::SessionEnded {
            subscriptions_dropped,
            interests_dropped,
            adapters_stopped,
        } => println!(
            "ended session (subscriptions dropped={subscriptions_dropped}, interests dropped={interests_dropped}, adapters stopped={adapters_stopped})"
        ),
        Response::SessionResumed { outcome } => println!("{}", describe_resume(outcome)),
        Response::WakeChecked { verdict, .. } => println!("wake: {}", wake_line(*verdict)),
        // Error is handled before rendering; nothing to print here.
        Response::Error { message } => eprintln!("error: {message}"),
    }
}

fn describe_resume(state: &ResumeState) -> String {
    match state {
        ResumeState::Resumed {
            subscriptions_restored,
            interests_restored,
            watches_ensured,
            watches_failed,
        } => format!(
            "resumed session (subscriptions restored={subscriptions_restored}, interests restored={interests_restored}, watches ensured running={watches_ensured}, watches failed to start={watches_failed})"
        ),
        ResumeState::RefusedSessionRecentlyEnded => {
            "refused: session ended moments ago (not resuming it yet)".to_string()
        }
    }
}

fn describe_sub(state: &SubscribeState) -> String {
    match state {
        SubscribeState::Subscribed {
            baseline: Some(offset),
        } => format!("new, baselined at offset {}", offset.0),
        SubscribeState::Subscribed { baseline: None } => {
            "new, empty topic (no baseline)".to_string()
        }
        SubscribeState::AlreadySubscribed => "already subscribed".to_string(),
        SubscribeState::RefusedSessionRecentlyEnded => {
            "refused: session recently ended (not resurrecting its inbox)".to_string()
        }
    }
}

/// Render the registered agent inboxes.
///
/// The liveness column is stated in full rather than as a bare `live`/`idle` flag,
/// because it is easy to over-read. It means "a process is still running this session",
/// which is NOT "this agent is idle" and NOT "this agent can be
/// woken" — a live agent may be mid-turn, and `mailbox doctor` is the only thing
/// that proves wakeability. A `send` to an agent that is not running still lands
/// durably, so the line says so rather than leaving the reader to guess.
///
/// The `<- you` marker is simply absent when the caller is not a session (a human at
/// a terminal), which is honest: there is no row to mark.
fn render_agents(agents: &[AgentSummary]) {
    if agents.is_empty() {
        println!("no agents registered (nobody is addressable yet)");
        return;
    }
    println!("{} agent(s):", agents.len());
    for agent in agents {
        let liveness = if agent.live {
            "running (a send reaches it; `mailbox doctor` proves it can be woken)"
        } else {
            "not running (a send still lands in its inbox)"
        };
        let me = if agent.is_self { "  <- you" } else { "" };
        println!(
            "  {}  inbox={}  {}{}",
            agent.session.as_str(),
            agent.inbox.as_str(),
            liveness,
            me
        );
    }
}

/// Render a `history` look-back, newest first (ADR-0032).
///
/// Two things this deliberately does that `read`'s renderer does not. Every line
/// is prefixed with its read-state, because the whole reason to run this is to
/// work out which events you had already consumed when a turn died — and `?` for
/// "no read-state to report" is kept visibly distinct from `unread`, since a
/// caller browsing a peer's inbox is being told nothing about that peer's cursor.
/// And the count line says the events were not consumed, because a command that
/// prints mail looks exactly like one that just drained it.
fn render_history(events: &[HistoryEvent]) {
    if events.is_empty() {
        println!("no events (nothing matched; history never consumes anything)");
        return;
    }
    println!(
        "{} event(s), newest first — nothing was consumed:",
        events.len()
    );
    for entry in events {
        let state = match entry.read {
            Some(true) => "read  ",
            Some(false) => "unread",
            None => "?     ",
        };
        println!(
            "  {} [{}] offset={} id={} body={}",
            state,
            entry.event.topic.as_str(),
            entry.event.offset.0,
            entry.event.id.0,
            entry.event.body
        );
        if let Some(subject) = &entry.event.subject {
            match subject.link() {
                Some(link) => println!("         · {} {}", subject.text(), link),
                None => println!("         · {}", subject.text()),
            }
        }
    }
}

fn render_topics(topics: &[TopicStatus]) {
    if topics.is_empty() {
        println!("no topics");
        return;
    }
    println!("{} topic(s):", topics.len());
    for topic in topics {
        // A topic with no events has no last-event time; say "-" rather than
        // inventing an epoch timestamp.
        let last = match topic.last_event_ms {
            Some(ms) => format!("{ms}ms"),
            None => "-".to_string(),
        };
        println!(
            "  {}  subscribers={} events={} last_event={}",
            topic.topic.as_str(),
            topic.subscribers,
            topic.events,
            last
        );
    }
}

/// Render a `status` snapshot, with the wake verdict the caller read locally.
///
/// The verdict is a parameter rather than something read in here: this stays a
/// renderer, and the one derivation lives at the edge that also has to answer for the
/// bridge being down.
fn render_status(report: &StatusReport, wake: Option<WakeVerdict>) {
    render_session_line(report.session.as_ref());
    // Above the inbox topic because it is the more load-bearing fact: an agent that
    // cannot be woken has nothing to gain from being addressable. The two lines answer
    // genuinely different questions — "can anything wake me?" (Claude Code bound this
    // process a socket) versus "can peers reach me?" (this session is subscribed to its
    // own topic on the bus) — and reading the second as the first is what once had an
    // agent distrust a correct `watch` refusal and go back to polling.
    //
    // Absent exactly when the caller is not a session, since both are read from the one
    // `resolve_session_optional`: no me, no verdict about me.
    if let Some(wake) = wake {
        println!("wake: {}", wake_line(wake));
    }
    render_status_body(report);
}

/// Who this snapshot is for — or that it is for nobody, and what that costs.
fn render_session_line(session: Option<&SessionStatus>) {
    match session {
        Some(session) => println!("session: {}", session.session.as_str()),
        None => println!("{NO_SESSION_LINE}"),
    }
}

/// What a caller that is not a session is told instead of an id: which parts of the
/// report are missing, and that this is normal rather than a failure. A human at a
/// terminal has no session id and no business inventing one.
const NO_SESSION_LINE: &str = "session: none (no CLAUDE_CODE_SESSION_ID or CODEX_THREAD_ID — wake, inbox, \
                               subscriptions and unread are per-session, so this is the \
                               bridge's half only)";

/// Everything in a status snapshot that comes from the bridge, with no wake verdict.
///
/// Split out so a caller holding no verdict has none to invent: `WakeVerdict::Unknown`
/// is the specific claim "the session registry could not be read", and printing it for
/// a verdict nobody looked up would be a sentence nothing established.
fn render_status_body(report: &StatusReport) {
    // The inbox-topic line answers "can peers reach me?" — the topic AND whether the
    // session is actually subscribed to it (registration is what makes a `send`
    // deliverable; see ADR-0007).
    if let Some(session) = &report.session {
        match &session.inbox {
            Some(inbox) => {
                let registered = if session.subscriptions.contains(inbox) {
                    "registered"
                } else {
                    "NOT registered — peers cannot send to this session"
                };
                println!("inbox topic: {} ({registered})", inbox.as_str());
            }
            None => println!("inbox topic: none (this session id cannot form an inbox topic)"),
        }
    }
    if report.watches.is_empty() {
        println!("watches: none");
    } else {
        println!("watches:");
        for watch in &report.watches {
            let (state, child) = match watch.state {
                WatchStateWire::Desired => ("desired", "not running".to_string()),
                WatchStateWire::Running { pid } => ("running", format!("pid {pid}")),
                WatchStateWire::Stopped => ("stopped", "stopped".to_string()),
                WatchStateWire::Failed => (
                    "failed",
                    "gave up after repeated crashes; retried each sweep while a session wants it"
                        .to_string(),
                ),
            };
            // The github entity is `repo#pr`; a stub is just its label (pr is an
            // unused 0 sentinel there, so showing `#0` would be noise).
            let entity = match watch.kind {
                WatchKindWire::GithubPr => format!("{}#{}", watch.repo, watch.pr),
                WatchKindWire::Stub
                | WatchKindWire::SlackChannel
                | WatchKindWire::SlackThread
                | WatchKindWire::GithubReviewRequests
                | WatchKindWire::SlackBot => watch.repo.clone(),
            };
            let skipping = match (&watch.skip, &watch.filters) {
                (Some(skip), _) if !skip.is_empty() => format!(" skip=[{skip}]"),
                (_, Some(filters)) if !filters.is_empty() => format!(" only=[{filters}]"),
                _ => String::new(),
            };
            // The bot watch is pushed to over Socket Mode, so it has no poll
            // interval to show.
            let interval = match watch.kind {
                WatchKindWire::SlackBot => "push".to_string(),
                WatchKindWire::GithubPr
                | WatchKindWire::Stub
                | WatchKindWire::SlackChannel
                | WatchKindWire::SlackThread
                | WatchKindWire::GithubReviewRequests => format_interval(watch.interval_ms),
            };
            println!(
                "  {} {}  state={} interest={} interval={} child={}{skipping}",
                kind_label(watch.kind),
                entity,
                state,
                watch.interest,
                interval,
                child
            );
        }
    }
    // Both lists are the caller's own, so a caller that is not a session gets neither.
    // "subscriptions: none" there would answer for a session nobody named — the same
    // false zero the `Option` on the wire exists to prevent.
    let Some(session) = &report.session else {
        return;
    };
    if session.subscriptions.is_empty() {
        println!("subscriptions: none");
    } else {
        // The count leads the list so the human line carries the same number
        // `--json`'s `subscription_count` does, rather than making a reader tally
        // the rows themselves.
        println!("subscriptions ({}):", session.subscription_count);
        for topic in &session.subscriptions {
            println!("  {}", topic.as_str());
        }
    }
    if session.unread.is_empty() {
        println!("unread: none");
    } else {
        println!("unread:");
        for topic in &session.unread {
            println!("  [{}] {}", topic.topic.as_str(), topic.unread);
        }
    }
}

fn kind_label(kind: WatchKindWire) -> &'static str {
    match kind {
        WatchKindWire::GithubPr => "github-pr",
        WatchKindWire::Stub => "stub",
        WatchKindWire::SlackChannel => "slack-channel",
        WatchKindWire::SlackThread => "slack-thread",
        WatchKindWire::GithubReviewRequests => "github-review-requests",
        WatchKindWire::SlackBot => "slack-bot",
    }
}

/// Render an interval given in milliseconds as `<n>s` when it is a whole number
/// of seconds (the github case), else `<n>ms` (so a sub-second stub interval is
/// shown honestly rather than truncated to `0s`).
fn format_interval(interval_ms: u64) -> String {
    if interval_ms != 0 && interval_ms.is_multiple_of(1000) {
        format!("{}s", interval_ms / 1000)
    } else {
        format!("{interval_ms}ms")
    }
}

/// Parse a topic at the CLI edge so a bad topic is a clean usage error, not a
/// round-trip to the daemon.
fn parse_topic(raw: &str) -> anyhow::Result<Topic> {
    Topic::parse(raw).with_context(|| format!("invalid topic {raw:?}"))
}

/// Parse an `owner/repo#number` PR spec into a [`GithubPrTarget`], validating it
/// through the same [`GithubPr`] grammar the daemon uses so the error is caught
/// early and identically.
fn parse_pr_spec(spec: &str) -> anyhow::Result<GithubPrTarget> {
    let (owner, rest) = spec
        .split_once('/')
        .with_context(|| format!("PR spec {spec:?} must be owner/repo#number"))?;
    let (repo, number) = rest
        .rsplit_once('#')
        .with_context(|| format!("PR spec {spec:?} must be owner/repo#number"))?;
    let number: u64 = number
        .parse()
        .with_context(|| format!("PR number {number:?} must be a positive integer"))?;
    // Validate through the domain grammar (rejects empty/delimiter-bearing
    // segments and zero) so the CLI error matches the daemon's.
    GithubPr::new(owner, repo, number).with_context(|| format!("invalid PR spec {spec:?}"))?;
    Ok(GithubPrTarget {
        owner: owner.to_string(),
        repo: repo.to_string(),
        number,
    })
}

/// Validate a stub label through the same `stub.<label>` grammar the daemon uses,
/// so a bad label is caught early and identically. Returns the label unchanged on
/// success (the daemon rebuilds the topic from it).
fn parse_stub_label(label: &str) -> anyhow::Result<String> {
    stub_topic(label).with_context(|| format!("invalid stub label {label:?}"))?;
    Ok(label.to_string())
}

/// Clap value parser for a GitHub login, so a bad one (or `@me`) is a usage error
/// before any request is sent.
fn parse_github_login(raw: &str) -> Result<GithubLogin, String> {
    GithubLogin::parse(raw).map_err(|err| err.to_string())
}

/// Clap value parser for `--repo`, so a repo that could not be spliced into a
/// search query is a usage error before any request is sent.
fn parse_github_repo(raw: &str) -> Result<GithubRepo, String> {
    GithubRepo::parse(raw).map_err(|err| err.to_string())
}

/// Clap value parser for `--skip`, so a bad filter is a usage error before any
/// request is sent.
fn parse_slack_filter(raw: &str) -> Result<SlackFilter, String> {
    SlackFilter::parse(raw).map_err(|err| err.to_string())
}

/// Parse a `watch slack-channel` argument: a channel id, or a Slack link to the
/// channel. A link to a message inside it is refused rather than quietly widened
/// to the whole channel, since the caller probably meant that message's thread.
fn parse_slack_channel(raw: &str) -> anyhow::Result<SlackWatch> {
    let slack = if raw.starts_with("https://") {
        SlackWatch::parse_link(raw)
    } else {
        SlackWatch::parse_channel_key(raw)
    }
    .with_context(|| format!("invalid slack channel {raw:?}"))?;
    match slack {
        SlackWatch::Channel { .. } => Ok(slack),
        SlackWatch::Thread { .. } => anyhow::bail!(
            "{raw:?} links to a message, not a channel; use `watch slack-thread` to follow its thread"
        ),
    }
}

/// Parse a `watch slack-thread` argument: `<channel-id>/<parent-ts>`, or a Slack
/// link to any message in the thread.
fn parse_slack_thread(raw: &str) -> anyhow::Result<SlackWatch> {
    let slack = if raw.starts_with("https://") {
        SlackWatch::parse_link(raw)
    } else {
        SlackWatch::parse_thread_key(raw)
    }
    .with_context(|| format!("invalid slack thread {raw:?}"))?;
    match slack {
        SlackWatch::Thread { .. } => Ok(slack),
        SlackWatch::Channel { .. } => anyhow::bail!(
            "{raw:?} links to a channel, not a thread; use `watch slack-channel` to watch it"
        ),
    }
}

/// Dispatch a `harness` subcommand. `session-start` and `cleanup` are socket clients
/// (register the inbox and resume the session / end it); the `install-*` setup
/// commands touch no bridge.
async fn run_harness(format: OutputFormat, args: HarnessArgs) -> anyhow::Result<ExitCode> {
    match args.command {
        HarnessCommand::SessionStart(args) => run_harness_session_start(args).await,
        HarnessCommand::Cleanup(args) => run_harness_cleanup(args).await,
        HarnessCommand::InstallHooks(args) => run_harness_install(format, args),
        HarnessCommand::InstallSkills(args) => run_harness_install_skills(format, args),
        HarnessCommand::InstallInbound(args) => run_harness_install_inbound(format, args),
        // `wake` is dispatched synchronously by `main` (a read-only peek needs no tokio
        // runtime) and never reaches here. `turn-end` re-registers the inbox over the
        // socket, so it IS dispatched here.
    }
}

/// The `SessionStart` hook: make this session addressable by its peers.
///
/// Wired with matcher `""`, so it fires on EVERY SessionStart source — `startup` AND
/// `resume`/`clear`/`compact` (ADR-0013). A resume is a fresh process that has lost
/// its predecessor's inbox registration, and running this on resume re-establishes
/// it. Idempotent, so re-running on a live session (a `compact`, say) is a no-op.
///
/// # It resumes the session's watches (ADR-0026)
///
/// After the inbox, it asks the bridge to restore whatever `cleanup` suspended when
/// this session last ended, and to make sure each of its watches has a running
/// adapter — a resumed session keeps its id, so without this it came back
/// addressable but deaf. With nothing suspended and every watch running, it changes
/// nothing.
///
/// The inbox goes first because it clears an aged tombstone the resume would
/// otherwise have to; both honour the same guard, so they agree either way.
///
/// # What it no longer does
///
/// It used to also arm a wake sentinel and print a `watchPaths` registration for it.
/// Both are gone with the sentinel channel (ADR-0021): a session is woken through the
/// inbox socket Claude Code binds for it, which needs nothing armed, nothing watched
/// and nothing registered. That also removes the ordering constraint this hook was
/// built around — the file had to exist before the watch went on it, or the first
/// write would be a CREATE the watch might never deliver.
///
/// **Fail-open, and never a wake.** A down bridge skips the registration and still
/// exits 0; there is no exit-2 anywhere on this path.
async fn run_harness_session_start(args: HookArgs) -> anyhow::Result<ExitCode> {
    let config =
        StorageConfig::from_env().context("resolving storage path for harness session-start")?;
    let session = hook_session("SessionStart", &args)?;

    register_inbox(&config, &session, "session-start").await;
    resume_watches(&config, &session).await;
    // Nobody has asked to be woken yet, so there is nobody to refuse. But a message to this
    // inbox would be lost on a daemon that cannot see the session, and the daemon can only
    // say that it is not running, so leave the reason where somebody will look.
    // A Claude Code session's own `subscribe` reports its one fault.
    if args.codex
        && let Some(fault) = wake_verdict(&config, &session, CHECK_WAKE_TIMEOUT)
            .await
            .fault()
    {
        error!(
            session = %session.as_str(),
            remedy = fault.remedy(),
            "registered a session that nothing can wake"
        );
    }
    Ok(ExitCode::SUCCESS)
}

/// The session a hook fired for, from the payload on stdin.
///
/// Both harnesses send a bare UUID, so only the flag our own installer wrote says which
/// harness it belongs to.
fn hook_session(event: &str, args: &HookArgs) -> anyhow::Result<SessionId> {
    let raw = HookInput::from_reader(std::io::stdin().lock())
        .with_context(|| format!("reading the {event} hook payload from stdin"))?
        .raw_session_id;
    if !args.codex {
        return Ok(SessionId::new(raw));
    }
    let thread = CodexThreadId::parse(&raw)
        .with_context(|| format!("reading the thread id in Codex's {event} hook payload"))?;
    Ok(SessionId::codex(&thread))
}

/// Ask the bridge to resume `session`'s suspended watches (ADR-0026). Best-effort
/// and fail-open like [`register_inbox`]: a down bridge must not fail the hook.
/// The suspended rows persist, so the next `SessionStart` tries again.
async fn resume_watches(config: &StorageConfig, session: &SessionId) {
    let request = Request::ResumeSession {
        session: session.clone(),
    };
    match client::send(&config.socket_path(), &request).await {
        Ok(Response::SessionResumed {
            outcome: ResumeState::RefusedSessionRecentlyEnded,
        }) => warn!(
            session = %session.as_str(),
            "did not resume the session's watches: session recently ended (tombstone guard); \
             they stay suspended until the next SessionStart"
        ),
        // Every field named, so a count added to `Resumed` is a compile error here
        // rather than a number this log silently never shows.
        Ok(Response::SessionResumed {
            outcome:
                ResumeState::Resumed {
                    subscriptions_restored,
                    interests_restored,
                    watches_ensured,
                    watches_failed,
                },
        }) => {
            if watches_failed > 0 {
                warn!(
                    session = %session.as_str(),
                    subscriptions_restored,
                    interests_restored,
                    watches_ensured,
                    watches_failed,
                    "resumed the session but some of its watches could not be started"
                );
            } else {
                info!(
                    session = %session.as_str(),
                    subscriptions_restored,
                    interests_restored,
                    watches_ensured,
                    "resumed the session's watches"
                );
            }
        }
        Ok(Response::Error { message }) => warn!(
            session = %session.as_str(),
            error = %message,
            "bridge could not resume the session's watches; continuing"
        ),
        Ok(other) => warn!(
            session = %session.as_str(),
            reply = ?other,
            "unexpected bridge reply while resuming the session's watches; continuing"
        ),
        Err(err) => warn!(
            session = %session.as_str(),
            error = %err,
            "bridge unreachable while resuming the session's watches; continuing"
        ),
    }
}

/// Ensure `session` is subscribed to its own inbox topic, over the socket
/// (always-on agent inboxes, ADR-0007).
///
/// `source` names the hook that called us (`"session-start"`, `"turn-end"`) and
/// rides every log line: since ADR-0013 both `session-start` (on a resume) and
/// `turn-end` (every `Stop`) re-register the inbox, and an operator diagnosing "why
/// didn't my resumed agent wake?" needs to tell a resume's SessionStart
/// re-registration apart from a Stop healing a lapsed one.
///
/// Idempotent by construction: `turn-end` runs on every `Stop`, and
/// `subscribe` is an idempotent no-op that leaves an existing delivery cursor
/// untouched — so a re-registration can neither duplicate the subscription nor
/// skip mail the agent has not read yet. Baseline-on-subscribe applies on the
/// FIRST registration, which is exactly right: an agent is not shown messages sent
/// before it existed.
///
/// Best-effort and silent on failure by design: this must never fail the hook. If
/// the bridge is down or errors, the probe that follows sees the same thing and
/// takes the fail-safe path (skip arming, no wake).
async fn register_inbox(config: &StorageConfig, session: &SessionId, source: &'static str) {
    let topic = match inbox_topic(session) {
        Ok(topic) => topic,
        Err(err) => {
            // Permanent and actionable: this session id will NEVER be addressable,
            // so peers can never `send` to it. Logged at error so it survives the
            // harness.log default filter (there is no transient retry that fixes it).
            error!(
                session = %session.as_str(),
                source,
                error = %err,
                "session id cannot form an inbox topic; not registering an inbox (peers cannot address this session)"
            );
            return;
        }
    };
    let request = Request::Subscribe {
        session: session.clone(),
        topic: topic.clone(),
        // The automatic inbox re-registration — the ONLY guarded subscribe. This is
        // the exact path that can race `SessionEnd`; the tombstone refuses it within
        // the window so a doomed post-teardown arm cannot resurrect the inbox
        // (ADR-0007). An explicit subscribe/watch instead takes the Explicit path.
        kind: SubscribeKind::AutoInbox,
    };
    match client::send(&config.socket_path(), &request).await {
        // The guard refused this registration: the session ended within the
        // tombstone window (the arm-vs-cleanup race, ADR-0007). Honest, not a
        // silent success — logged at warn so it is visible in harness.log.
        Ok(Response::Subscribed {
            outcome: SubscribeState::RefusedSessionRecentlyEnded,
            ..
        }) => warn!(
            session = %session.as_str(),
            source,
            topic = %topic.as_str(),
            "did not register the agent inbox: session recently ended (tombstone guard); \
             the next SessionStart re-registers it once the guard lapses (ADR-0013). \
             Taking a turn does NOT heal it — the Stop hook that once did was deleted \
             by ADR-0021"
        ),
        Ok(Response::Subscribed { outcome, .. }) => info!(
            session = %session.as_str(),
            source,
            topic = %topic.as_str(),
            outcome = %describe_sub(&outcome),
            "registered the session's agent inbox"
        ),
        Ok(Response::Error { message }) => warn!(
            session = %session.as_str(),
            source,
            error = %message,
            "bridge could not register the agent inbox; continuing (arming stays fail-safe)"
        ),
        Ok(other) => warn!(
            session = %session.as_str(),
            source,
            reply = ?other,
            "unexpected bridge reply while registering the agent inbox; continuing"
        ),
        Err(err) => warn!(
            session = %session.as_str(),
            source,
            error = %err,
            "bridge unreachable while registering the agent inbox; continuing (arming stays fail-safe)"
        ),
    }
}

/// The `SessionEnd` hook: suspend the session's subscriptions + interests on the
/// bridge (which stops any adapter whose last interest this session held). They are
/// kept, not dropped, so `session-start` can restore them if this session id is
/// resumed (ADR-0026). Best-effort: a down bridge must not fail the hook.
///
/// A transient bridge failure is RETRIED a few times (brief backoff) so a
/// momentary blip does not leak the session's interest. If every attempt fails,
/// the card-08 TTL sweeper is the ultimate backstop: an un-torn-down interest
/// ages out via its `last_seen` (exactly the hard-died-session case it exists for)
/// — so we log and exit 0 rather than build a durable pending-end queue for MVP.
async fn run_harness_cleanup(args: HookArgs) -> anyhow::Result<ExitCode> {
    let config = StorageConfig::from_env().context("resolving storage path for harness cleanup")?;
    let session = hook_session("SessionEnd", &args)?;

    end_session_with_retry(&config, &session).await;
    Ok(ExitCode::SUCCESS)
}

/// Number of `EndSession` attempts before deferring to the TTL sweeper.
const CLEANUP_END_SESSION_ATTEMPTS: u32 = 4;
/// Base backoff between `EndSession` retries (doubles each attempt).
const CLEANUP_END_SESSION_BACKOFF: std::time::Duration = std::time::Duration::from_millis(200);

/// Ask the bridge to end the session, retrying transient failures with backoff.
/// A serviced `Error` reply is NOT retried (it is deterministic); only an
/// unreachable/transport failure is. Never returns an error — cleanup is
/// best-effort, backstopped by the TTL sweeper.
async fn end_session_with_retry(config: &StorageConfig, session: &SessionId) {
    let request = Request::EndSession {
        session: session.clone(),
    };
    let mut backoff = CLEANUP_END_SESSION_BACKOFF;
    for attempt in 1..=CLEANUP_END_SESSION_ATTEMPTS {
        match client::send(&config.socket_path(), &request).await {
            Ok(Response::SessionEnded {
                subscriptions_dropped,
                interests_dropped,
                adapters_stopped,
            }) => {
                info!(
                    session = %session.as_str(),
                    attempt,
                    subscriptions_dropped,
                    interests_dropped,
                    adapters_stopped,
                    "ended session on the bridge (suspended interests/subscriptions for a resume)"
                );
                return;
            }
            Ok(Response::Error { message }) => {
                // Deterministic business failure — retrying will not help.
                warn!(session = %session.as_str(), error = %message, "bridge could not end session cleanly; TTL sweeper will reconcile");
                return;
            }
            Ok(_) => {
                warn!(session = %session.as_str(), "unexpected bridge reply to end-session; TTL sweeper will reconcile");
                return;
            }
            Err(err) if attempt < CLEANUP_END_SESSION_ATTEMPTS => {
                warn!(session = %session.as_str(), attempt, error = %err, backoff_ms = backoff.as_millis(), "bridge unreachable during cleanup; retrying");
                tokio::time::sleep(backoff).await;
                backoff *= 2;
            }
            Err(err) => {
                warn!(session = %session.as_str(), attempts = CLEANUP_END_SESSION_ATTEMPTS, error = %err, "bridge unreachable during cleanup; leaving interest for the TTL sweeper (waiter already reaped)");
                return;
            }
        }
    }
}

/// What the user still has to do after `install-hooks --codex`.
const CODEX_TRUST_STEP: &str = "Codex runs a new hook only after you approve it. The next \
     time it starts it says \"Hooks need review\": review them and trust the two \
     agent-mailbox ones. Until then Codex skips them, and the session cannot be messaged.";

/// `install-hooks`: validate the timing, then merge the snippet into the Claude
/// Code settings file — `--settings <path>` if given, else `~/.claude/settings.json`
/// **when it exists** — and always print the snippet too.
///
/// The three outcomes come from ONE resolved
/// [`SettingsTarget`](mailbox_harness::install::SettingsTarget), matched
/// exhaustively below, so a print-only run always arrives with its reason. With no
/// settings file (and no `--settings`) this writes nothing at all: conjuring a
/// `settings.json` on a machine with no Claude Code is not ours to do.
fn run_harness_install(format: OutputFormat, args: InstallHooksArgs) -> anyhow::Result<ExitCode> {
    use mailbox_harness::install::{BackupPolicy, SettingsTarget};

    let mailbox_bin = match args.mailbox_bin {
        Some(path) => mailbox_harness::install::abs_bin(&path).with_context(|| {
            format!(
                "--mailbox-bin {} cannot be made absolute, and a hook must not be \
                 installed with a path that resolves against the hook's own cwd",
                path.display()
            )
        })?,
        None => mailbox_harness::install::default_mailbox_bin(std::env::current_exe()),
    };
    let spec = mailbox_harness::install::HookInstallSpec { mailbox_bin };
    // Resolve the destination ONCE (env at this edge; the decision itself is pure).
    let (harness, snippet, target) = if args.codex {
        (
            "Codex",
            mailbox_harness::install::codex_hooks_snippet(&spec),
            mailbox_harness::install::codex_hooks_target(args.settings),
        )
    } else {
        (
            "Claude Code",
            mailbox_harness::install::hooks_snippet(&spec),
            mailbox_harness::install::settings_target(args.settings),
        )
    };

    // Emit the snippet BEFORE attempting the merge. It does not depend on the merge,
    // and a failed merge is precisely when the user needs it: hand-installation is
    // then their only route, so the fallback must not be suppressed by the failure
    // it exists for. In `--json` mode the snippet IS the stdout contract, so every
    // human note goes to stderr and never pollutes parseable stdout.
    if format.is_json() {
        println!("{}", serde_json::to_string(&snippet)?);
    } else {
        println!("{}", serde_json::to_string_pretty(&snippet)?);
    }

    match &target {
        SettingsTarget::Explicit(path) | SettingsTarget::DefaultFound(path) => {
            // The default path edits the user's real config with no confirmation, so
            // it keeps a `.bak`; an explicitly named file does not get littered.
            let backup = match &target {
                SettingsTarget::DefaultFound(_) => BackupPolicy::Keep,
                _ => BackupPolicy::Skip,
            };
            let report = mailbox_harness::install::merge_hooks_file(path, &snippet, backup)
                .with_context(|| {
                    format!(
                        "merging the agent-mailbox hooks into {} (your settings were NOT modified; the snippet above can be installed by hand)",
                        path.display()
                    )
                })?;
            note(format, &merged_note(&report));
            if args.codex {
                eprintln!("{CODEX_TRUST_STEP}");
            }
        }
        SettingsTarget::NoDefault {
            looked_at: Some(path),
        } => note(
            format,
            &format!(
                "no {harness} settings found at {}; printed the snippet instead — pass --settings <path> to create one",
                path.display()
            ),
        ),
        SettingsTarget::NoDefault { looked_at: None } => note(
            format,
            &format!(
                "no home to resolve {harness} settings under (neither AGENT_MAILBOX_HOME nor HOME is set, or it is not absolute); printed the snippet instead — pass --settings <path> to choose one"
            ),
        ),
    }

    let flag = if args.codex { " --codex" } else { "" };
    eprintln!(
        "next: run `mailbox harness install-skills{flag}` to install the agent-mailbox skill"
    );
    Ok(ExitCode::SUCCESS)
}

/// `install-inbound`: set `crossSessionInbound: "accept"` so a `bypassPermissions`
/// session can RECEIVE mailbox wakes on its inbox socket (ADR-0020).
///
/// # Why this is a separate, opt-in command
///
/// With no value set, Claude Code decides per message from both sessions' permission
/// classes. A session running `--dangerously-skip-permissions` HOLDS an arriving
/// message for human approval and drops it after ~5 minutes — so the bridge's wakes
/// never land, silently. `accept` fixes that, and in doing so re-opens unattended
/// delivery in exactly the configuration the guard exists for: an agent that acts
/// without asking, now taking direction from any process running as the same user.
///
/// That trade is the operator's to make. `install-hooks` therefore never does this,
/// and this command exists so that saying yes is explicit, reversible, and reported.
fn run_harness_install_inbound(
    format: OutputFormat,
    args: InstallInboundArgs,
) -> anyhow::Result<ExitCode> {
    use mailbox_harness::install::{BackupPolicy, InboundState, SettingsTarget};
    use std::cell::RefCell;

    let target = mailbox_harness::install::settings_target(args.settings);

    let (path, backup) = match &target {
        SettingsTarget::Explicit(path) => (path, BackupPolicy::Skip),
        SettingsTarget::DefaultFound(path) => (path, BackupPolicy::Keep),
        SettingsTarget::NoDefault { looked_at } => {
            // Nothing to edit, and conjuring a settings.json on a machine with no
            // Claude Code is not ours to do (same stance as `install-hooks`).
            let where_we_looked = match looked_at {
                Some(path) => format!("no Claude Code settings found at {}", path.display()),
                None => "no home to resolve Claude Code settings under (neither \
                         AGENT_MAILBOX_HOME nor HOME is set, or it is not absolute)"
                    .to_string(),
            };
            note(
                format,
                &format!(
                    "{where_we_looked}; nothing was changed — pass --settings <path> to choose one"
                ),
            );
            return Ok(ExitCode::SUCCESS);
        }
    };

    // What the successful merge actually read, recorded by the merge itself rather
    // than by a second read: the closure re-runs on every compare-and-swap retry, so
    // this ends up holding what the winning attempt saw, with no race to misreport.
    let seen = RefCell::new(InboundState::Unset);
    let report = mailbox_harness::install::merge_settings_file(path, backup, |existing| {
        *seen.borrow_mut() = mailbox_harness::install::inbound_state(&existing);
        mailbox_harness::install::set_inbound_accept(existing)
    })
    .with_context(|| {
        format!(
            "setting {} in {} (your settings were NOT modified)",
            mailbox_harness::install::INBOUND_SETTING_KEY,
            path.display()
        )
    })?;

    let before = seen.into_inner();
    let what_changed = match &before {
        InboundState::Accept => format!(
            "{} was already \"accept\" in {}; nothing changed",
            mailbox_harness::install::INBOUND_SETTING_KEY,
            report.written.display()
        ),
        InboundState::Unset => format!(
            "set {} = \"accept\" in {}",
            mailbox_harness::install::INBOUND_SETTING_KEY,
            report.written.display()
        ),
        InboundState::Other(previous) => format!(
            "changed {} from \"{previous}\" to \"accept\" in {}",
            mailbox_harness::install::INBOUND_SETTING_KEY,
            report.written.display()
        ),
        // They had SOMETHING there, even if we could not read it as a policy. Saying
        // "set" would understate what we just did to their config.
        InboundState::Unreadable => format!(
            "replaced an unreadable {} value with \"accept\" in {}",
            mailbox_harness::install::INBOUND_SETTING_KEY,
            report.written.display()
        ),
    };
    note(format, &what_changed);
    if let Some(backup) = &report.backup {
        note(
            format,
            &format!("previous settings saved to {}", backup.display()),
        );
    }

    // Say plainly what was just widened. A setup command that quietly loosens a
    // security default and prints only "done" is how an operator ends up not knowing.
    if before != InboundState::Accept {
        eprintln!(
            "note: this session class now accepts messages from any process running as you, \
             without a prompt. That is what lets the bridge wake a --dangerously-skip-permissions \
             session; it also means anything else running as you can direct that agent. Undo by \
             removing the key, or setting it to \"hold\" or \"refuse\"."
        );
    }
    Ok(ExitCode::SUCCESS)
}

/// What a successful merge tells the user: where the hooks actually landed —
/// naming the *resolved* file when a symlink was followed, since a dotfiles user's
/// hooks land in their tracked repo, not at the path they typed — and the backup.
fn merged_note(report: &mailbox_harness::install::MergeReport) -> String {
    let mut message = format!(
        "merged agent-mailbox hooks into {}",
        report.written.display()
    );
    if let Some(link) = &report.via_symlink {
        message.push_str(&format!(
            " (via the symlink {}, which was followed, not replaced)",
            link.display()
        ));
    }
    if let Some(backup) = &report.backup {
        message.push_str(&format!(
            "; your previous settings are at {}",
            backup.display()
        ));
    }
    message
}

/// A human note that belongs on stdout — unless `--json` is on, where stdout is a
/// machine contract and the note would corrupt it, so it goes to stderr instead
/// (the same split `install-skills` makes for its pointer and warnings).
fn note(format: OutputFormat, message: &str) {
    if format.is_json() {
        eprintln!("{message}");
    } else {
        println!("{message}");
    }
}

/// `install-skills`: write every embedded skill to `<skills-dir>/<name>/SKILL.md`
/// (atomically), reporting per skill whether it was created / updated / unchanged
/// / replaced-symlink.
///
/// The skill body is compiled into this binary, so the command works with no repo
/// checked out — see `mailbox_harness::skills` for why it is embedded, why an
/// unreadable existing skill is repaired rather than fatal, and why the write is
/// atomic.
///
/// A failure still renders what DID install before returning non-zero: with more
/// than one skill, "it failed" without naming what landed is not actionable.
fn run_harness_install_skills(
    format: OutputFormat,
    args: InstallSkillsArgs,
) -> anyhow::Result<ExitCode> {
    let skills_dir = match args.skills_dir {
        Some(dir) => dir,
        None if args.codex => mailbox_harness::skills::codex_skills_dir()
            .context("resolving Codex's skills directory")?,
        None => mailbox_harness::skills::default_skills_dir()
            .context("resolving the default skills directory")?,
    };

    match mailbox_harness::skills::install_skills(&skills_dir) {
        Ok(report) => {
            render_skill_report(format, &report)?;
            let flag = if args.codex { " --codex" } else { "" };
            eprintln!("next: run `mailbox harness install-hooks{flag}` to wire the wake hooks");
            Ok(ExitCode::SUCCESS)
        }
        Err(err) => {
            // Report the skills that DID land before failing, so a partial install
            // is never invisible (this is empty today, and won't be once a second
            // skill exists). Each failure is logged with its own cause, because the
            // error chain only carries the first.
            render_skill_report(format, &err.installed)?;
            for failure in &err.failures {
                error!(
                    skill = %failure.name,
                    error = %failure.error,
                    "could not install skill"
                );
            }
            Err(anyhow::Error::from(err))
                .with_context(|| format!("installing skills into {}", skills_dir.display()))
        }
    }
}

/// Render an install report.
///
/// In `--json` mode the report IS the stdout contract, so it is always printed
/// (even when empty) and nothing else goes to stdout. In human mode an empty
/// report prints nothing — on a failed install the error is the message, and
/// "installed 0 skill(s)" would just be noise above it.
///
/// A replaced symlink is warned about on stderr in both modes: a user who
/// deliberately symlinked their SKILL.md into a checkout needs to be told it is
/// now a plain copy.
fn render_skill_report(
    format: OutputFormat,
    report: &mailbox_harness::skills::InstallReport,
) -> anyhow::Result<()> {
    use mailbox_harness::skills::SkillOutcome;

    for skill in &report.skills {
        info!(
            skill = %skill.name,
            path = %skill.path.display(),
            outcome = skill.outcome.as_str(),
            "installed skill"
        );
    }

    if format.is_json() {
        println!("{}", serde_json::to_string(report)?);
    } else if !report.skills.is_empty() {
        for skill in &report.skills {
            println!(
                "{} {} -> {}",
                skill.outcome.as_str(),
                skill.name,
                skill.path.display()
            );
        }
        println!(
            "installed {} skill(s) into {}",
            report.skills.len(),
            report.skills_dir.display()
        );
    }

    for skill in &report.skills {
        if skill.outcome == SkillOutcome::ReplacedSymlink {
            eprintln!(
                "warning: {} was a symlink and is now a regular file ({}); any live-edit link into a checkout is gone",
                skill.name,
                skill.path.display()
            );
        }
    }
    Ok(())
}

/// `doctor`: report which sessions can be woken, and which cannot.
///
/// Read-only, and it answers with no daemon, so it still works when the daemon is the
/// broken thing. A daemon that is there is asked about Codex sessions, because it is the
/// one that runs `codex` (ADR-0038).
///
/// It no longer *probes*: there is nothing to bump and nothing to wait for. Reachability
/// is now two readable facts — is the process alive, and did Claude Code bind it an inbox
/// socket — so this is a read, not an experiment (ADR-0021).
///
/// That also removes the caveat the probe carried: a session could not measure itself,
/// because running the command made it busy. A read has no such blind spot, so
/// `doctor` now reports honestly on the session that invoked it.
///
/// **Exits 1 if any session is a fault**, so a supervisor can gate on it.
async fn run_doctor(format: OutputFormat, args: DoctorArgs) -> anyhow::Result<ExitCode> {
    let (claude, codex) = match args.session {
        Some(session) => match session.harness() {
            Harness::ClaudeCode => (claude_report(Some(session))?, Vec::new()),
            Harness::Codex(_) => (FleetReport::default(), vec![session]),
        },
        None => {
            let codex: Vec<SessionId> = CodexThreads::open()
                .threads()
                .map(SessionId::codex)
                .collect();
            let claude = if !codex.is_empty() && claude_is_absent() {
                FleetReport::default()
            } else {
                claude_report(None)?
            };
            (claude, codex)
        }
    };

    let mut report = claude;
    let config = StorageConfig::from_env().context("resolving storage path")?;
    // One wait for all of them, or a stuck daemon would cost one per session.
    let deadline = tokio::time::Instant::now() + CHECK_WAKE_TIMEOUT;
    for session in codex {
        let patience = deadline.saturating_duration_since(tokio::time::Instant::now());
        report.sessions.push(SessionReport {
            verdict: wake_verdict(&config, &session, patience).await,
            name: None,
            session,
        });
    }
    if report.sessions.is_empty() {
        note(
            format,
            "no Claude Code or Codex sessions are registered on this machine",
        );
        return Ok(ExitCode::SUCCESS);
    }

    if format.is_json() {
        println!("{}", doctor_json(&report));
    } else {
        render_doctor(&report, args.all);
    }

    Ok(if report.has_fault() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

/// Whether Claude Code has never run here, as opposed to being unreadable.
fn claude_is_absent() -> bool {
    mailbox::claude_registry::sessions_dir_from_env().is_ok_and(|dir| !dir.exists())
}

/// `doctor`'s report on one Claude Code session, or every registered one.
fn claude_report(only: Option<SessionId>) -> anyhow::Result<FleetReport> {
    let registry = mailbox::claude_registry::ClaudeRegistry::open()?;
    let sessions = match only {
        Some(session) => vec![session],
        None => mailbox::doctor::registered_sessions(&registry),
    };
    if sessions.is_empty() {
        return Ok(FleetReport::default());
    }

    // An unreadable sessions directory is UNKNOWN, not empty: reporting every session
    // as `gone` would be a confident lie, which is the failure mode this command exists
    // to end.
    let live = mailbox::claude_registry::live_from(&registry).context(
        "could not read Claude Code's sessions directory, so no session's reachability \
         can be determined",
    )?;
    Ok(mailbox::doctor::report(&sessions, &registry, &live))
}

/// Human output: one line per session, a count, and — ONCE — what to do about it.
///
/// The remedy is a footer rather than a per-row note on purpose. A fleet where the
/// feature gate is off has every session in the same state, and repeating six lines of
/// explanation twenty times buries the one line that says how many there are.
fn render_doctor(report: &FleetReport, show_all: bool) {
    for entry in &report.sessions {
        if !show_all && entry.verdict.fault().is_none() {
            continue;
        }
        println!(
            "{:<10} {}  {}",
            entry.verdict.label(),
            entry.session.as_str(),
            entry.name.as_deref().unwrap_or("-")
        );
    }
    let mut counts = format!(
        "{} session(s): {} reachable, {} cannot be woken, {} gone",
        report.sessions.len(),
        report.reachable(),
        report.faults().count(),
        report.gone()
    );
    if report.unknown() > 0 {
        counts.push_str(&format!(", {} unknown", report.unknown()));
    }
    println!("{counts}");
    let mut remedies: Vec<&str> = Vec::new();
    for fault in report.faults() {
        if !remedies.contains(&fault.remedy()) {
            remedies.push(fault.remedy());
        }
    }
    for remedy in remedies {
        println!("\n{remedy}");
    }
}

/// `--json`: the whole report, stable field names for a supervisor to gate on.
fn doctor_json(report: &FleetReport) -> String {
    let sessions: Vec<serde_json::Value> = report
        .sessions
        .iter()
        .map(|entry| {
            serde_json::json!({
                "session": entry.session.as_str(),
                "reachability": entry.verdict,
                "name": entry.name,
                "fault": entry.verdict.fault().is_some(),
            })
        })
        .collect();
    serde_json::json!({
        "result": "doctor",
        "sessions": sessions,
        "reachable": report.reachable(),
        "no_inbox": report.no_inbox(),
        "gone": report.gone(),
        "faults": report.faults().count(),
        "unknown": report.unknown(),
    })
    .to_string()
}

/// Convenience for `main`: turn the `--json` flag into an [`OutputFormat`].
pub fn output_format(json: bool) -> OutputFormat {
    OutputFormat::from_json_flag(json)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mailbox::doctor::WakeFault;

    fn app_posts() -> SlackFilters {
        SlackFilters::new(vec![
            SlackFilter::parse("user=U0AB7RJSQBE,app=A08SF47R6P4").unwrap(),
        ])
    }

    fn watch_slack(skip: SlackFilters) -> Request {
        Request::WatchSlack {
            session: SessionId::new("s"),
            target: SlackWatch::parse_channel_key("C0C83CXLUL8").unwrap(),
            interval_secs: 60,
            skip,
        }
    }

    fn watched(skip: Option<SlackFilters>) -> Response {
        Response::Watched {
            topic: Topic::parse("slack.channel.C0C83CXLUL8").unwrap(),
            interest: 1,
            subscribe: SubscribeState::AlreadySubscribed,
            skip,
            filters: None,
            push_topic: None,
        }
    }

    fn watch_pr(pushes: PushWakes) -> Request {
        Request::Watch {
            session: SessionId::new("s"),
            target: GithubPrTarget {
                owner: "o".to_string(),
                repo: "r".to_string(),
                number: 1,
            },
            interval_secs: 60,
            pushes,
        }
    }

    fn watched_pr(push_topic: Option<&str>) -> Response {
        Response::Watched {
            topic: Topic::parse("github.pr.o/r#1").unwrap(),
            interest: 1,
            subscribe: SubscribeState::AlreadySubscribed,
            skip: None,
            filters: None,
            push_topic: push_topic.map(|topic| Topic::parse(topic).unwrap()),
        }
    }

    /// A daemon that predates push topics drops `pushes` and replies without a
    /// push topic. Calling that success would promise a wake that never comes.
    #[test]
    fn a_reply_without_the_push_topic_asked_for_is_a_failure() {
        let message = unapplied_push(&watch_pr(PushWakes::Wake), &watched_pr(None))
            .expect("an old daemon's reply must not pass");
        assert!(message.contains("WITHOUT --push"), "{message}");
        assert!(message.contains("mailbox serve"), "{message}");
        assert_eq!(
            unapplied_push(
                &watch_pr(PushWakes::Wake),
                &watched_pr(Some("github.pr-push.o/r#1"))
            ),
            None
        );
        assert_eq!(
            unapplied_push(&watch_pr(PushWakes::Ignore), &watched_pr(None)),
            None,
            "an old daemon asked for no pushes did what was asked"
        );
    }

    /// A daemon that predates filters records the watch and replies with no
    /// `skip`. Calling that success would promise quiet the agent will not get.
    #[test]
    fn a_reply_without_the_filters_asked_for_is_a_failure() {
        let message = unapplied_filters(&watch_slack(app_posts()), &watched(None))
            .expect("an old daemon's reply must not pass");
        assert!(message.contains("WITHOUT the --skip filters"), "{message}");
        assert!(message.contains("mailbox serve"), "{message}");
        assert!(
            unapplied_filters(
                &watch_slack(app_posts()),
                &watched(Some(SlackFilters::default()))
            )
            .is_some(),
            "a reply recording other filters must not pass either"
        );

        assert_eq!(
            unapplied_filters(&watch_slack(app_posts()), &watched(Some(app_posts()))),
            None
        );
        assert_eq!(
            unapplied_filters(&watch_slack(SlackFilters::default()), &watched(None)),
            None,
            "no filters asked, none needed"
        );
    }

    /// A daemon from before ADR-0037 records a review-request watch unfiltered
    /// and echoes no `filters`; that must not read as success.
    #[test]
    fn a_review_request_reply_without_the_filters_asked_for_is_a_failure() {
        let arg_direct = ReviewRequestFilters::new(
            [GithubRepo::parse("RelevanceAI/arg").unwrap()],
            RequestRoute::Direct,
        );
        let watch = |filters| Request::WatchReviewRequests {
            session: SessionId::new("s"),
            login: GithubLogin::parse("octocat").unwrap(),
            interval_secs: 60,
            filters,
        };
        let reply = |filters| Response::Watched {
            topic: Topic::parse("github.review-requests.octocat").unwrap(),
            interest: 1,
            subscribe: SubscribeState::AlreadySubscribed,
            skip: None,
            filters,
            push_topic: None,
        };
        let message = unapplied_filters(&watch(arg_direct.clone()), &reply(None))
            .expect("an old daemon's reply must not pass");
        assert!(
            message.contains("WITHOUT the --repo/--direct-only filters"),
            "{message}"
        );
        assert_eq!(
            unapplied_filters(&watch(arg_direct.clone()), &reply(Some(arg_direct))),
            None
        );
        assert_eq!(
            unapplied_filters(&watch(ReviewRequestFilters::default()), &reply(None)),
            None,
            "no filters asked, none needed"
        );
    }

    #[test]
    fn review_request_flags_parse_into_the_whole_filter_set() {
        let cli = Cli::try_parse_from([
            "mailbox",
            "watch",
            "github-review-requests",
            "octocat",
            "--repo",
            "RelevanceAI/arg",
            "--repo",
            "RelevanceAI/relevance-api-node",
            "--direct-only",
        ])
        .unwrap();
        let Command::Watch(WatchArgs {
            target: WatchTargetCmd::GithubReviewRequests(args),
        }) = cli.command
        else {
            panic!("expected watch github-review-requests");
        };
        assert_eq!(
            args.filters().to_string(),
            "--repo relevanceai/arg --repo relevanceai/relevance-api-node --direct-only"
        );
        assert!(
            Cli::try_parse_from([
                "mailbox",
                "watch",
                "github-review-requests",
                "octocat",
                "--repo",
                "arg",
            ])
            .is_err(),
            "a repo without its owner is a usage error"
        );
    }

    /// The bot watch takes the same filters, so an old daemon must be caught
    /// for it too.
    #[test]
    fn the_bot_watch_is_checked_for_unapplied_filters_too() {
        let watch_bot = |skip| Request::WatchSlackBot {
            session: SessionId::new("s"),
            skip,
        };
        assert!(unapplied_filters(&watch_bot(app_posts()), &watched(None)).is_some());
        assert_eq!(
            unapplied_filters(&watch_bot(app_posts()), &watched(Some(app_posts()))),
            None
        );
        assert_eq!(
            unapplied_filters(&watch_bot(SlackFilters::default()), &watched(None)),
            None
        );
    }

    #[test]
    fn skip_flags_parse_into_a_filter_set_and_a_bad_one_is_a_usage_error() {
        let cli = Cli::try_parse_from([
            "mailbox",
            "watch",
            "slack-channel",
            "C0C83CXLUL8",
            "--skip",
            "app=A08SF47R6P4,user=U0AB7RJSQBE",
            "--skip",
            "user=U0AB7RJSQBE,app=A08SF47R6P4",
        ])
        .unwrap();
        let Command::Watch(WatchArgs {
            target: WatchTargetCmd::SlackChannel(args),
        }) = cli.command
        else {
            panic!("expected watch slack-channel");
        };
        assert_eq!(
            args.skip.into_filters(),
            app_posts(),
            "one filter, said twice"
        );

        let err = Cli::try_parse_from([
            "mailbox",
            "watch",
            "slack-thread",
            "C0C83CXLUL8/1791349480.652779",
            "--skip",
            "text=lol",
        ])
        .unwrap_err();
        assert!(err.to_string().contains("not supported"), "{err}");
    }

    /// Agents mostly have a Slack link in hand, so both commands take one; each
    /// refuses the other's kind of link rather than guessing what was meant.
    #[test]
    fn the_bot_watch_takes_skip_filters_and_no_target() {
        let cli = Cli::try_parse_from([
            "mailbox",
            "watch",
            "slack-bot",
            "--skip",
            "user=U0AB7RJSQBE",
        ])
        .unwrap();
        let Command::Watch(WatchArgs {
            target: WatchTargetCmd::SlackBot(args),
            ..
        }) = cli.command
        else {
            panic!("expected watch slack-bot");
        };
        assert_eq!(args.skip.into_filters().iter().count(), 1);
        assert!(Cli::try_parse_from(["mailbox", "watch", "slack-bot", "C0C83CXLUL8"]).is_err());
        assert!(Cli::try_parse_from(["mailbox", "unwatch", "slack-bot"]).is_ok());
    }

    #[test]
    fn slack_watch_arguments_accept_ids_and_links_and_refuse_the_wrong_kind() {
        let base = "https://tryrelevance.slack.com/archives/C0C83CXLUL8";
        let channel = SlackWatch::parse_channel_key("C0C83CXLUL8").unwrap();
        let thread = SlackWatch::parse_thread_key("C0C83CXLUL8/1791349480.652779").unwrap();
        assert_eq!(parse_slack_channel("C0C83CXLUL8").unwrap(), channel);
        assert_eq!(parse_slack_channel(base).unwrap(), channel);
        assert_eq!(
            parse_slack_thread("C0C83CXLUL8/1791349480.652779").unwrap(),
            thread
        );
        assert_eq!(
            parse_slack_thread(&format!("{base}/p1791349480652779")).unwrap(),
            thread
        );
        assert!(parse_slack_channel(&format!("{base}/p1791349480652779")).is_err());
        assert!(parse_slack_thread(base).is_err());
        assert!(parse_slack_channel("#team-arg-agent-watercooler").is_err());
    }

    /// Each unit means what it says, and the arithmetic is checked at the boundary
    /// where a caller would notice: `--since 7d` must be a week, not seven of
    /// something else.
    #[test]
    fn lookback_units_parse_to_their_durations() {
        assert_eq!(parse_lookback("90s").unwrap(), Duration::from_secs(90));
        assert_eq!(parse_lookback("30m").unwrap(), Duration::from_secs(1_800));
        assert_eq!(parse_lookback("2h").unwrap(), Duration::from_secs(7_200));
        assert_eq!(parse_lookback("7d").unwrap(), Duration::from_secs(604_800));
        // Surrounding whitespace is a shell artefact, not a different request.
        assert_eq!(parse_lookback(" 2h ").unwrap(), Duration::from_secs(7_200));
    }

    /// A bare number is REFUSED rather than assumed, and the refusal names the
    /// units that exist.
    ///
    /// This is the load-bearing half of the parser. `--since 30` means half a
    /// minute to one reader and half an hour to another, and guessing wrong hands
    /// back a truncated window that looks exactly like a complete one — the caller
    /// concludes nothing else happened. A rejected flag cannot do that.
    #[test]
    fn lookback_refuses_what_it_would_have_to_guess_at() {
        let bare = parse_lookback("30").unwrap_err();
        assert!(bare.contains("needs a unit"), "{bare}");
        assert!(
            bare.contains("2h"),
            "the error shows the shape wanted: {bare}"
        );

        let unknown = parse_lookback("5w").unwrap_err();
        assert!(unknown.contains("unknown unit"), "{unknown}");
        assert!(
            unknown.contains('d'),
            "and points at the units that do exist: {unknown}"
        );

        assert!(parse_lookback("abc").is_err(), "no leading number");
        assert!(parse_lookback("").is_err(), "empty is not a duration");
        assert!(parse_lookback("h").is_err(), "a unit with no count");

        // A count that cannot be a real lookback is a typo, and saying so beats
        // silently clamping to some arbitrary ceiling.
        let huge = parse_lookback("999999999999999999999d");
        assert!(huge.is_err(), "an absurd lookback is refused: {huge:?}");

        // The millisecond ceiling, pinned at its exact boundary. Both counts parse
        // as `u64` seconds, so only the `* 1000` check separates them — the one
        // that used to wrap into a 384ms window.
        assert!(parse_lookback("18446744073709551s").is_ok());
        assert!(parse_lookback("18446744073709552s").is_err());

        let zero = parse_lookback("0s").unwrap_err();
        assert!(zero.contains("empty window"), "{zero}");
        // Units are exact and lowercase; anything else is a guess we refuse.
        assert!(parse_lookback("2H").is_err());
        assert!(parse_lookback("1.5h").is_err());
    }

    /// Every state of knowledge gets its own words, and the two that no integration
    /// test can reach — a caller cannot be `Gone`, and `Unregistered` needs a registry
    /// that has never seen it — are pinned here.
    ///
    /// This is the line an idle agent reads to decide whether being woken is something
    /// it can rely on, so a branch that silently lost its wording (or gained the wrong
    /// one) would send it back to polling with everything still compiling.
    #[test]
    fn every_wake_verdict_has_its_own_line() {
        let line = |wake| wake_line(wake);

        assert_eq!(
            line(WakeVerdict::Known(Reachability::Reachable)),
            "reachable"
        );

        for (fault, label) in [
            (WakeFault::NoInbox, "no-inbox"),
            (WakeFault::NoUsableCodex, "no-usable-codex"),
            (WakeFault::OtherCodexHome, "other-codex-home"),
            (WakeFault::OldBridge, "old-bridge"),
        ] {
            assert_eq!(
                line(WakeVerdict::Known(Reachability::Fault(fault))),
                format!("{label} — {}", fault.remedy()),
                "a fault must carry its remedy, never a dangling dash"
            );
        }

        assert_eq!(
            line(WakeVerdict::Known(Reachability::Unregistered)),
            "unregistered — Claude Code has no record of this session",
            "not a fault, and it must not read like one"
        );

        assert_eq!(
            line(WakeVerdict::Known(Reachability::Gone)),
            "gone — no live process for this session",
            "unreachable for the caller, but said plainly rather than panicked on"
        );

        assert_eq!(
            line(WakeVerdict::Unknown),
            "unknown — could not read this session's state, or could not ask the bridge \
             about it, which is not evidence either way",
            "an unreadable registry is not evidence of a fault (ADR-0009)"
        );
    }

    /// The wake verdict may only ever ride on a status snapshot: `StatusJson` flattens
    /// whatever it is handed, so a mismatched reply would emit a document tagged as
    /// something else while carrying a `wake` key — which a status line reads as a
    /// status. Unreachable today (the daemon answers a `Status` request with `Status`),
    /// which is exactly why it is pinned by a test rather than by trust.
    #[test]
    fn a_reply_that_is_not_a_status_snapshot_is_refused() {
        let snapshot = StatusReport {
            watches: Vec::new(),
            session: Some(SessionStatus {
                session: SessionId::new("s"),
                inbox: None,
                subscriptions: Vec::new(),
                subscription_count: 0,
                unread: Vec::new(),
            }),
        };
        assert!(expect_status(&Response::Status(snapshot)).is_ok());

        let wrong = Response::SessionEnded {
            subscriptions_dropped: 0,
            interests_dropped: 0,
            adapters_stopped: 0,
        };
        assert_eq!(
            expect_status(&wrong),
            Err("the bridge answered `status` with a different kind of reply")
        );
    }

    /// `wake` rides on the document only when there is a session to be a verdict about.
    /// In process, because this is a serialisation contract: `unknown` would be the
    /// specific false claim "the registry could not be read", and `null` is a word a
    /// status line would print.
    #[test]
    fn the_wake_key_is_present_for_a_session_and_absent_for_nobody() {
        let with_session = Response::Status(StatusReport {
            watches: Vec::new(),
            session: Some(SessionStatus {
                session: SessionId::new("s"),
                inbox: None,
                subscriptions: Vec::new(),
                subscription_count: 0,
                unread: Vec::new(),
            }),
        });
        let value = serde_json::to_value(StatusJson {
            response: &with_session,
            wake: Some(WakeVerdict::Known(Reachability::Reachable)),
        })
        .unwrap();
        assert_eq!(value["wake"], "reachable");
        assert_eq!(value["session"], "s", "and it sits beside the session keys");

        let without_session = Response::Status(StatusReport {
            watches: Vec::new(),
            session: None,
        });
        let value = serde_json::to_value(StatusJson {
            response: &without_session,
            wake: None,
        })
        .unwrap();
        assert!(
            value.get("wake").is_none(),
            "a verdict about nobody is not a verdict; got {value}"
        );
    }

    const THREAD: &str = "01a2690f-d5c4-7953-abe8-3bb2fff475a0";

    #[test]
    fn a_session_id_comes_from_the_env_value_verbatim_but_trimmed() {
        assert_eq!(
            session_from_env_values("from-claude-env", ""),
            Ok(Some(SessionId::new("from-claude-env")))
        );
        // Trimmed for the same reason the value is validated at all: a shell can
        // hand us a trailing newline, and that is the same session.
        assert_eq!(
            session_from_env_values("  real  ", ""),
            Ok(Some(SessionId::new("real")))
        );
    }

    /// An empty `$CLAUDE_CODE_SESSION_ID` names NO session, so it must fail loudly
    /// rather than bind an anonymous empty one. This was the sharp edge of the old
    /// `--session` flag: `--session "$MAILBOX_SESSION_ID"` (which the skill had to warn
    /// agents away from) expanded to `--session ""` in an agent's shell and, being an
    /// explicit flag, won the precedence — binding a phantom session the agent then
    /// could not be woken on.
    #[test]
    fn an_empty_or_blank_session_env_value_names_nobody() {
        for blank in ["", "   ", "\n"] {
            assert_eq!(session_from_env_values(blank, blank), Ok(None));
        }
    }

    #[test]
    fn a_codex_thread_id_names_that_codex_session() {
        assert_eq!(
            session_from_env_values("", &format!("{THREAD}\n")),
            Ok(Some(SessionId::new(format!("codex-{THREAD}"))))
        );
        assert!(matches!(
            session_from_env_values("", "not-a-thread"),
            Err(IdentityError::CodexThread(_))
        ));
    }

    /// An agent started from inside the other inherits its variable. Picking either one
    /// would sometimes read, and so consume, the other session's mail.
    #[test]
    fn two_session_ids_are_refused_with_the_way_out() {
        let refusal = session_from_env_values("claude-session", THREAD)
            .unwrap_err()
            .to_string();
        assert!(
            refusal.contains("env -u CLAUDE_CODE_SESSION_ID mailbox")
                && refusal.contains("env -u CODEX_THREAD_ID mailbox"),
            "{refusal}"
        );
    }

    fn subject_args(subject: Option<&str>, link: Option<&str>) -> SubjectArgs {
        SubjectArgs {
            subject: subject.map(str::to_string),
            link: link.map(str::to_string),
        }
    }

    #[test]
    fn subject_flags_parse_into_the_subject_the_wire_carries() {
        assert_eq!(subject_args(None, None).parse().unwrap(), None);

        let parsed = subject_args("  new   comment ".into(), Some("https://example.com/c/1"))
            .parse()
            .unwrap()
            .expect("a subject");
        assert_eq!(parsed.text(), "new comment", "normalized on the way in");
        assert_eq!(parsed.link(), Some("https://example.com/c/1"));

        // A subject that says nothing is a mistake worth reporting, not a silent
        // no-op: the flag was passed on purpose.
        let err = subject_args(Some("   "), None).parse().unwrap_err();
        assert!(format!("{err}").contains("--subject"), "{err}");

        // Likewise a link with nothing to describe it. clap's `requires` normally
        // stops this reaching us; the rule lives here so it holds anyway.
        let err = subject_args(None, Some("https://example.com/x"))
            .parse()
            .unwrap_err();
        assert!(format!("{err}").contains("needs a --subject"), "{err}");
    }

    #[test]
    fn send_target_accepts_a_bare_session_or_a_full_inbox_topic() {
        assert_eq!(parse_send_target("s-b").unwrap(), SessionId::new("s-b"));
        assert_eq!(
            parse_send_target("agent.s-b").unwrap(),
            SessionId::new("s-b")
        );
        // A dotted session id survives both spellings identically.
        assert_eq!(parse_send_target("a.b").unwrap(), SessionId::new("a.b"));
        assert_eq!(
            parse_send_target("agent.a.b").unwrap(),
            SessionId::new("a.b")
        );
    }

    #[test]
    fn send_target_rejects_an_unaddressable_target() {
        // A malformed inbox topic is an error, not a session id literally named
        // "agent." — the user clearly meant an inbox.
        assert!(parse_send_target("agent.").is_err());
        // A session id that cannot form a topic at all.
        assert!(parse_send_target("has space").is_err());
        assert!(parse_send_target("a/b").is_err());
    }

    #[test]
    fn send_body_builds_from_text_or_a_json_object() {
        let from_text = send_body(Some("hello".to_string()), None).unwrap();
        assert_eq!(from_text["text"], serde_json::json!("hello"));

        let from_body = send_body(None, Some(r#"{"kind":"review-done"}"#.to_string())).unwrap();
        assert_eq!(from_body["kind"], serde_json::json!("review-done"));

        // A bare poke is allowed: from a peer, the `from` stamp is enough on its own.
        assert!(send_body(None, None).unwrap().is_empty());
    }

    #[test]
    fn send_body_rejects_a_non_object_body() {
        // There would be nowhere to stamp `from` on a scalar or an array.
        for bad in ["[1,2]", "\"just a string\"", "7", "not json at all"] {
            assert!(
                send_body(None, Some(bad.to_string())).is_err(),
                "expected {bad:?} to be rejected"
            );
        }
    }
}

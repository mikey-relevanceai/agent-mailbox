//! Is this session reachable? Read the answer, rather than probing for it
//! ([ADR-0021](../../docs/adr/0021-delete-the-sentinel-fallback.md)).
//!
//! # Why this is now a read and not a probe
//!
//! Under the retired sentinel path, wakeability was an emergent property of six
//! components — a file, a `watchPaths` registration, a basename matcher, a hook, its
//! exit code, and a store re-check — any of which could fail silently. Nothing could
//! be *read* to find out whether it still worked, so ADR-0016 built an active probe:
//! bump each sentinel, wait for the hook to stamp an ack, and call a session deaf if
//! it stayed quiet. That probe existed because the mechanism was unobservable.
//!
//! The inbox socket is observable. A session either has one bound or it does not,
//! Claude Code says which in its own registry, and delivery either succeeds or
//! returns an error at the moment of publish. So the question "can this agent be
//! woken?" is answered by reading two facts:
//!
//! 1. Is its process alive? (the process table — a registry file outlives its process)
//! 2. Did Claude Code bind it an inbox socket, and is that socket still there?
//!
//! No bump, no ack, no waiting, no budget, no turn-boundary stamps to tell "busy"
//! from "deaf" — a session that is mid-turn is just as reachable as an idle one,
//! because the message queues rather than needing an edge to land on.
//!
//! # The one fault a Claude Code session can have
//!
//! [`WakeFault::NoInbox`]: the process is alive, but Claude Code gave it no socket,
//! so **nothing can wake it** — not this bridge, not a peer agent, not anything. It is
//! not something the mailbox can fix: the session must be restarted. `mailbox watch` and `mailbox subscribe` refuse up front
//! for the same reason, so in practice this is only reached by a session whose socket
//! went away after it subscribed.
//!
//! # Codex sessions (ADR-0038)
//!
//! Two other facts: does a process hold the thread's lock, and does the `codex` that would
//! queue the wake work? Both depend on the environment, and the environment that matters
//! is the daemon's. So the CLI asks the daemon, and [`codex_wake_verdict`] combines its
//! answer with whether the CLI itself sees the session running. Without a daemon's answer
//! a running session is `unknown`, never `reachable`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use tracing::{debug, warn};

use mailbox_harness::home::codex_home_in_use;
use mailbox_protocol::{CodexThreadId, Harness, SessionId};

use crate::claude_registry::{ClaudeRegistry, live_from};
use crate::codex_queue::{CodexCli, CodexQueueError};
use crate::codex_threads::CodexThreads;
use crate::liveness::Liveness;

const NO_INBOX_REMEDY: &str = "Claude Code bound this session no inbox socket, so nothing can wake it. \
     Restart the session. If it persists, the cross-session messaging gate is off \
     for it: set \"env\": {\"CLAUDE_CODE_HARBOR_KITE\": \"1\"} in ~/.claude/settings.json \
     (user scope only — project settings are ignored) and start a NEW session; the \
     gate is read once at startup. Also check `claude --version` (2.1.226+).";

const NO_USABLE_CODEX_REMEDY: &str = "The mailbox daemon has no working `codex` to wake this session with: it found none, or \
     the one it found does not run or has no `queue` command (its log says which). Set \
     MAILBOX_CODEX_BIN to the absolute path of a current one in the environment `mailbox \
     serve` runs in, and restart it.";

const OTHER_CODEX_HOME_REMEDY: &str = "This Codex session is running, but the mailbox daemon cannot see it: the daemon \
     looks in its own CODEX_HOME (~/.codex when unset), and this session uses another. \
     Start `mailbox serve` with the same CODEX_HOME as the session.";

const OLD_BRIDGE_REMEDY: &str = "The running mailbox daemon predates Codex support, so it cannot wake this \
     session. Restart `mailbox serve` with this version.";

/// Why a running session cannot be woken. Every one needs a human.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeFault {
    /// Claude Code bound it no inbox socket. Not fixable from here; the session has to
    /// be restarted.
    NoInbox,
    /// A Codex session, and no working `codex` to queue its wake with.
    NoUsableCodex,
    /// A Codex session in a Codex home the daemon does not look in.
    OtherCodexHome,
    /// A Codex session, and a daemon from before Codex support.
    OldBridge,
}

impl WakeFault {
    /// What to do about it. Total, so a fault is never reported with no way out.
    pub fn remedy(&self) -> &'static str {
        match self {
            WakeFault::NoInbox => NO_INBOX_REMEDY,
            WakeFault::NoUsableCodex => NO_USABLE_CODEX_REMEDY,
            WakeFault::OtherCodexHome => OTHER_CODEX_HOME_REMEDY,
            WakeFault::OldBridge => OLD_BRIDGE_REMEDY,
        }
    }
}

/// Whether a session can be woken, and if not, why not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reachability {
    /// Live process, and a way to wake it. A publish to a topic it subscribes to will
    /// reach it.
    Reachable,

    /// Live process that nothing can wake.
    Fault(WakeFault),

    /// No live process. Normal — sessions end — and NOT a fault. Reporting
    /// a finished session as broken is what once made a real bug look ten times bigger
    /// than it was.
    Gone,

    /// Claude Code has never registered this session, so we know nothing about it —
    /// it may be a harness that is neither Claude Code nor Codex.
    ///
    /// Distinct from [`Reachability::Gone`] on purpose: "it ended" and "I cannot see
    /// it" are different answers, and only the second is a reason to withhold
    /// judgement. ADR-0021's refusal gate turns on exactly this distinction.
    Unregistered,
}

impl Reachability {
    /// A stable one-word label for output and `--json`.
    pub fn label(&self) -> &'static str {
        match self {
            Reachability::Reachable => "reachable",
            Reachability::Fault(WakeFault::NoInbox) => "no-inbox",
            Reachability::Fault(WakeFault::NoUsableCodex) => "no-usable-codex",
            Reachability::Fault(WakeFault::OtherCodexHome) => "other-codex-home",
            Reachability::Fault(WakeFault::OldBridge) => "old-bridge",
            Reachability::Gone => "gone",
            Reachability::Unregistered => "unregistered",
        }
    }
}

/// What we know about whether a session can be woken — **including not knowing**.
///
/// [`Reachability`] is what a registry read *concluded*; this is what the reader
/// actually has, and the two are not the same when the registry could not be read at
/// all. Modelled as a variant rather than an `Option<Reachability>` because
/// [`WakeVerdict::Unknown`] is an answer with its own meaning, not a missing one:
/// absence of evidence is not evidence of absence (ADR-0009), and an `Option` invites
/// exactly the collapse that rule forbids — `unwrap_or(NoInbox)`, or an `if let Some`
/// that quietly skips the case. As a variant it has to be matched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeVerdict {
    /// Read from the harness's own state.
    Known(Reachability),
    /// The harness's state could not be located or read, or the daemon that would wake a
    /// Codex session did not say whether it can. NOT a fault, and never to be reported as
    /// one.
    Unknown,
}

impl WakeVerdict {
    const ALL: [WakeVerdict; 8] = [
        WakeVerdict::Known(Reachability::Reachable),
        WakeVerdict::Known(Reachability::Fault(WakeFault::NoInbox)),
        WakeVerdict::Known(Reachability::Fault(WakeFault::NoUsableCodex)),
        WakeVerdict::Known(Reachability::Fault(WakeFault::OtherCodexHome)),
        WakeVerdict::Known(Reachability::Fault(WakeFault::OldBridge)),
        WakeVerdict::Known(Reachability::Gone),
        WakeVerdict::Known(Reachability::Unregistered),
        WakeVerdict::Unknown,
    ];

    /// A stable one-word label, for `--json` and for the head of a human line.
    ///
    /// `unknown` is deliberately a word rather than a null: the consumer is a Claude
    /// Code status line, which prints what it reads.
    pub fn label(&self) -> &'static str {
        match self {
            WakeVerdict::Known(reachability) => reachability.label(),
            WakeVerdict::Unknown => "unknown",
        }
    }

    /// The fault, when a running session cannot be woken.
    pub fn fault(&self) -> Option<WakeFault> {
        match self {
            WakeVerdict::Known(Reachability::Fault(fault)) => Some(*fault),
            WakeVerdict::Known(
                Reachability::Reachable | Reachability::Gone | Reachability::Unregistered,
            )
            | WakeVerdict::Unknown => None,
        }
    }
}

/// Whether a Codex session can be woken, from whether this process sees it running and
/// what the daemon said.
///
/// The daemon does the waking, so its answer stands. Except that a daemon looking in
/// another Codex home cannot say that a session has ended, only that it is not there.
pub fn codex_wake_verdict(seen_here: Liveness, daemon: DaemonVerdict) -> WakeVerdict {
    let if_running = |verdict| match seen_here {
        Liveness::Live => verdict,
        Liveness::NotLive => WakeVerdict::Known(Reachability::Gone),
        Liveness::Unknown => WakeVerdict::Unknown,
    };
    let fault = |fault| WakeVerdict::Known(Reachability::Fault(fault));
    match daemon {
        DaemonVerdict::NoAnswer => if_running(WakeVerdict::Unknown),
        DaemonVerdict::PredatesCodex => if_running(fault(WakeFault::OldBridge)),
        DaemonVerdict::Answered { verdict, home } => match (home, verdict) {
            (DaemonHome::Other, WakeVerdict::Known(Reachability::Gone) | WakeVerdict::Unknown) => {
                if_running(fault(WakeFault::OtherCodexHome))
            }
            (DaemonHome::Other | DaemonHome::Same, verdict) => verdict,
        },
    }
}

/// What the daemon said when asked about a Codex session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DaemonVerdict {
    Answered {
        verdict: WakeVerdict,
        home: DaemonHome,
    },
    /// It did not understand the question, so it cannot wake Codex either.
    PredatesCodex,
    /// None is running, or it did not answer in time, or not in words we know.
    NoAnswer,
}

/// Whether the daemon looks for Codex sessions where this process does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DaemonHome {
    Same,
    Other,
}

impl DaemonHome {
    /// Compare the daemon's Codex home with this process's. Resolved first, because one
    /// directory can be named through a symlink.
    pub fn of(daemon: Option<&Path>) -> Self {
        Self::comparing(daemon, codex_home_in_use().as_deref())
    }

    fn comparing(daemon: Option<&Path>, ours: Option<&Path>) -> Self {
        let resolved = |home: &Path| home.canonicalize().unwrap_or_else(|_| home.to_path_buf());
        if daemon.map(resolved) == ours.map(resolved) {
            Self::Same
        } else {
            Self::Other
        }
    }
}

/// Serialised as its [`WakeVerdict::label`], so every `--json` emission site gets the
/// same word from the type rather than from remembering to ask for it. Hand-written
/// rather than derived because the wire form is that one word, not a tagged enum.
impl serde::Serialize for WakeVerdict {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.label())
    }
}

impl<'de> serde::Deserialize<'de> for WakeVerdict {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let label = <String as serde::Deserialize>::deserialize(deserializer)?;
        WakeVerdict::ALL
            .into_iter()
            .find(|verdict| verdict.label() == label)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown wake verdict {label:?}")))
    }
}

/// One session's verdict.
#[derive(Debug, Clone)]
pub struct SessionReport {
    pub session: SessionId,
    pub verdict: WakeVerdict,
    /// Claude Code's display name, when it has one. For humans reading the table.
    pub name: Option<String>,
}

/// The fleet's verdicts, in the order asked for.
#[derive(Debug, Clone, Default)]
pub struct FleetReport {
    pub sessions: Vec<SessionReport>,
}

impl FleetReport {
    /// Sessions that can be woken.
    pub fn reachable(&self) -> usize {
        self.count(WakeVerdict::Known(Reachability::Reachable))
    }

    /// Claude Code sessions that are alive and have no inbox socket.
    pub fn no_inbox(&self) -> usize {
        self.count(WakeVerdict::Known(Reachability::Fault(WakeFault::NoInbox)))
    }

    /// Sessions whose process has ended. Not a fault.
    pub fn gone(&self) -> usize {
        self.count(WakeVerdict::Known(Reachability::Gone))
    }

    /// Sessions whose harness's state could not be read. Not a fault either.
    pub fn unknown(&self) -> usize {
        self.count(WakeVerdict::Unknown)
    }

    fn count(&self, want: WakeVerdict) -> usize {
        self.sessions.iter().filter(|r| r.verdict == want).count()
    }

    /// The fault of every session that is alive and cannot be woken. Each needs a human.
    pub fn faults(&self) -> impl Iterator<Item = WakeFault> {
        self.sessions.iter().filter_map(|r| r.verdict.fault())
    }

    pub fn has_fault(&self) -> bool {
        self.faults().next().is_some()
    }
}

/// Read the reachability of Claude Code `sessions` from `registry`.
///
/// Pure over its inputs — the registry and the live-process set are both injected —
/// so every verdict is unit-testable without a process table or a real `~/.claude`.
pub fn report(
    sessions: &[SessionId],
    registry: &ClaudeRegistry,
    live: &BTreeSet<SessionId>,
) -> FleetReport {
    let sessions = sessions
        .iter()
        .map(|session| SessionReport {
            verdict: WakeVerdict::Known(reachability_of(session, registry, live)),
            name: registry.get(session).and_then(|e| e.name.clone()),
            session: session.clone(),
        })
        .collect();
    FleetReport { sessions }
}

/// The ONE definition of "can this Claude Code session be woken?".
///
/// Every caller that acts on the answer goes through here and matches the enum
/// exhaustively — `doctor` to report it, and `subscribe`/`watch` to refuse on it. That
/// is deliberate: they used to be two independent `if`-chains with slightly different
/// state spaces, so a change to one silently did not reach the other. Adding a variant
/// now breaks compilation at every place that decides something.
pub fn reachability_of(
    session: &SessionId,
    registry: &ClaudeRegistry,
    live: &BTreeSet<SessionId>,
) -> Reachability {
    let Some(entry) = registry.get(session) else {
        // Not "gone": Claude Code has never heard of it, which is what a non-Claude
        // harness also looks like.
        return Reachability::Unregistered;
    };
    if !live.contains(session) {
        // A registry entry outlives its process, so liveness is decided by the process
        // table and never by the presence of a file.
        return Reachability::Gone;
    }
    if entry.inbox_socket().is_some() {
        Reachability::Reachable
    } else {
        Reachability::Fault(WakeFault::NoInbox)
    }
}

/// The daemon's own verdict on one session, and the Codex home it looked in.
///
/// It runs `codex`, because this is the process whose `codex` has to work.
pub async fn daemon_wake_verdict(session: &SessionId) -> (WakeVerdict, Option<PathBuf>) {
    let home = codex_home_in_use();
    let verdict = match session.harness() {
        Harness::ClaudeCode => claude_verdict(session),
        Harness::Codex(thread) => match codex_liveness(&thread, home.as_deref()) {
            Liveness::Unknown => WakeVerdict::Unknown,
            Liveness::NotLive => WakeVerdict::Known(Reachability::Gone),
            Liveness::Live => match CodexCli::find(home.as_deref()) {
                Ok(codex) => verdict_on(codex.check().await),
                Err(error) => verdict_on(Err(error)),
            },
        },
    };
    debug!(
        session = session.as_str(),
        ?home,
        ?verdict,
        "checked a session's wake path"
    );
    (verdict, home)
}

/// What a check of the daemon's `codex` says about a running session. A fault makes
/// `subscribe` refuse, so it takes proof.
fn verdict_on(check: Result<(), CodexQueueError>) -> WakeVerdict {
    match check {
        Ok(()) => WakeVerdict::Known(Reachability::Reachable),
        Err(error) if error.is_permanent() => {
            warn!(%error, "`codex` does not work, so no Codex session can be woken");
            WakeVerdict::Known(Reachability::Fault(WakeFault::NoUsableCodex))
        }
        Err(error) => {
            warn!(%error, "could not check that `codex` works");
            WakeVerdict::Unknown
        }
    }
}

fn codex_liveness(thread: &CodexThreadId, home: Option<&Path>) -> Liveness {
    home.map(CodexThreads::read_home)
        .unwrap_or_default()
        .liveness(thread)
}

/// Read one session's wake verdict from what is on disk, with no daemon involved.
///
/// The convenience wrapper the CLI uses when it has a session and no registry in hand:
/// `status` to report the verdict, `subscribe`/`watch` to refuse on it. Both get the
/// answer from [`reachability_of`], so the command that reports and the command that
/// refuses cannot disagree — an agent told `wake: reachable` by one and "nothing can
/// wake it" by the other distrusts both, and falls back to polling.
///
/// Deliberately local, so the answer survives the bridge being down: it reads Claude
/// Code's registry and the process table, exactly as `doctor` does. For a Codex session
/// that is not enough to say `reachable`; see [`wake_verdict_given`].
pub fn wake_verdict(session: &SessionId) -> WakeVerdict {
    wake_verdict_given(session, DaemonVerdict::NoAnswer)
}

/// [`wake_verdict`], with the daemon's answer about a Codex session.
pub fn wake_verdict_given(session: &SessionId, daemon: DaemonVerdict) -> WakeVerdict {
    match session.harness() {
        Harness::ClaudeCode => claude_verdict(session),
        Harness::Codex(thread) => {
            let seen_here = codex_liveness(&thread, codex_home_in_use().as_deref());
            codex_wake_verdict(seen_here, daemon)
        }
    }
}

fn claude_verdict(session: &SessionId) -> WakeVerdict {
    // Two distinct ways to know nothing, and only one of them leaves a trace of its
    // own: `read_dir` warns about a directory it could not read, while a directory
    // that cannot even be RESOLVED never reaches it. Logged here so a fleet of
    // `wake: unknown` sessions is explainable rather than merely puzzling — `doctor`
    // says the same thing on stderr for the same error.
    let Ok(registry) = ClaudeRegistry::open().inspect_err(|error| {
        warn!(
            %error,
            "could not resolve Claude Code's sessions directory; this session's wake \
             verdict is unknown"
        );
    }) else {
        return WakeVerdict::Unknown;
    };
    let Some(live) = live_from(&registry) else {
        return WakeVerdict::Unknown;
    };
    WakeVerdict::Known(reachability_of(session, &registry, &live))
}

/// Every session Claude Code currently knows about, for a fleet-wide `doctor --all`.
pub fn registered_sessions(registry: &ClaudeRegistry) -> Vec<SessionId> {
    registry.sessions().map(|s| s.session_id.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    /// Build a registry from literal entries, so the verdicts are tested against the
    /// shape Claude Code actually writes rather than a hand-built struct.
    fn registry_with(dir: &Path, entries: &[(&str, u32, Option<&Path>)]) -> ClaudeRegistry {
        for (session, pid, socket) in entries {
            let socket_field = match socket {
                Some(path) => format!(r#","messagingSocketPath":"{}""#, path.display()),
                None => String::new(),
            };
            std::fs::write(
                dir.join(format!("{pid}.json")),
                format!(
                    r#"{{"pid":{pid},"sessionId":"{session}","name":"n","updatedAt":1{socket_field}}}"#
                ),
            )
            .unwrap();
        }
        ClaudeRegistry::read_dir(dir)
    }

    fn live(ids: &[&str]) -> BTreeSet<SessionId> {
        ids.iter().map(|s| SessionId::new(*s)).collect()
    }

    /// The three verdicts, and which one is the fault.
    #[test]
    fn a_live_session_with_a_socket_is_reachable_and_one_without_is_the_fault() {
        let dir = tempfile::TempDir::new().unwrap();
        let socket = dir.path().join("a.sock");
        std::fs::write(&socket, b"").unwrap();
        let registry = registry_with(
            dir.path(),
            &[("has-inbox", 10, Some(&socket)), ("no-inbox", 11, None)],
        );

        let out = report(
            &[SessionId::new("has-inbox"), SessionId::new("no-inbox")],
            &registry,
            &live(&["has-inbox", "no-inbox"]),
        );

        assert_eq!(
            out.sessions[0].verdict,
            WakeVerdict::Known(Reachability::Reachable)
        );
        assert_eq!(out.sessions[1].verdict.fault(), Some(WakeFault::NoInbox));
        assert!(
            out.has_fault(),
            "a live session nothing can wake is the one thing worth reporting"
        );
        assert_eq!((out.reachable(), out.no_inbox(), out.gone()), (1, 1, 0));
    }

    /// A finished session is NOT a fault. Reporting one as broken is what once made a
    /// real bug look ten times bigger than it was (ADR-0016's lesson, kept).
    #[test]
    fn a_session_whose_process_has_ended_is_gone_not_a_fault() {
        let dir = tempfile::TempDir::new().unwrap();
        let socket = dir.path().join("a.sock");
        std::fs::write(&socket, b"").unwrap();
        let registry = registry_with(dir.path(), &[("finished", 10, Some(&socket))]);

        // Registered, socket present — but no live process.
        let out = report(&[SessionId::new("finished")], &registry, &live(&[]));

        assert_eq!(
            out.sessions[0].verdict,
            WakeVerdict::Known(Reachability::Gone)
        );
        assert!(!out.has_fault(), "a session that ended is not a fault");
    }

    /// A registry entry outlives its process, so presence in the registry must never
    /// be read as liveness — the mistake ADR-0017 was written about, restated for this
    /// artefact.
    #[test]
    fn a_stale_registry_entry_does_not_count_as_live() {
        let dir = tempfile::TempDir::new().unwrap();
        // pid 1 is alive but is not ours; a pid that cannot exist is plainly dead.
        let registry = registry_with(dir.path(), &[("ghost", 4_000_000_000, None)]);

        assert_eq!(
            live_from(&registry),
            Some(BTreeSet::new()),
            "an entry whose process is gone must not be reported live"
        );
    }

    /// **Absence of evidence is not evidence of absence.** An unreadable sessions
    /// directory must report UNKNOWN, never an authoritative empty set — the startup
    /// reconcile and the TTL sweep both act destructively on "nothing is live", so
    /// handing them a confident empty set stops every watch and reaps live agents'
    /// interests. That is ADR-0009's bug, and this branch reintroduced it once already
    /// by folding an unreadable directory into an empty registry.
    #[test]
    fn an_unreadable_sessions_directory_reports_unknown_not_empty() {
        let registry = ClaudeRegistry::read_dir(std::path::Path::new("/nonexistent/xyzzy"));

        assert!(!registry.is_readable());
        assert_eq!(
            live_from(&registry),
            None,
            "a directory we could not read must not be reported as zero live sessions"
        );
    }

    /// A session Claude Code has never registered is UNREGISTERED, not gone. "It ended"
    /// and "I cannot see it" are different answers, and only the second is a reason to
    /// withhold judgement — the refusal gate in `subscribe`/`watch` turns on exactly
    /// this distinction.
    #[test]
    fn a_session_claude_code_never_registered_is_unregistered_not_gone() {
        let dir = tempfile::TempDir::new().unwrap();
        let registry = registry_with(dir.path(), &[]);

        let out = report(&[SessionId::new("stranger")], &registry, &live(&[]));

        assert_eq!(
            out.sessions[0].verdict,
            WakeVerdict::Known(Reachability::Unregistered)
        );
        assert!(!out.has_fault(), "an unknown session is not a fault");
    }

    const REACHABLE: WakeVerdict = WakeVerdict::Known(Reachability::Reachable);
    const GONE: WakeVerdict = WakeVerdict::Known(Reachability::Gone);

    /// The daemon does the waking, from an environment of its own. What the CLI sees is
    /// never enough to promise a wake.
    #[test]
    fn a_running_codex_session_is_what_the_daemon_says_it_is() {
        let running = |daemon| codex_wake_verdict(Liveness::Live, daemon);
        let fault = |fault| WakeVerdict::Known(Reachability::Fault(fault));
        let no_codex = fault(WakeFault::NoUsableCodex);

        assert_eq!(running(DaemonVerdict::NoAnswer), WakeVerdict::Unknown);
        assert_eq!(
            running(DaemonVerdict::PredatesCodex),
            fault(WakeFault::OldBridge)
        );
        for verdict in [REACHABLE, no_codex, GONE, WakeVerdict::Unknown] {
            assert_eq!(running(same_home(verdict)), verdict);
        }
        for verdict in [REACHABLE, no_codex] {
            assert_eq!(running(other_home(verdict)), verdict);
        }
        for blind in [GONE, WakeVerdict::Unknown] {
            assert_eq!(running(other_home(blind)), fault(WakeFault::OtherCodexHome));
        }
    }

    fn same_home(verdict: WakeVerdict) -> DaemonVerdict {
        DaemonVerdict::Answered {
            verdict,
            home: DaemonHome::Same,
        }
    }

    fn other_home(verdict: WakeVerdict) -> DaemonVerdict {
        DaemonVerdict::Answered {
            verdict,
            home: DaemonHome::Other,
        }
    }

    /// A session we do not see running is never a fault, whatever the daemon is.
    #[test]
    fn a_codex_session_not_seen_running_is_never_a_fault() {
        for (seen, verdict) in [
            (Liveness::NotLive, GONE),
            (Liveness::Unknown, WakeVerdict::Unknown),
        ] {
            for daemon in [
                other_home(GONE),
                DaemonVerdict::PredatesCodex,
                DaemonVerdict::NoAnswer,
            ] {
                assert_eq!(codex_wake_verdict(seen, daemon), verdict);
            }
        }
    }

    /// `subscribe` refuses on a fault, so a slow `codex` must not be one. Nor may it be
    /// called working.
    #[test]
    fn a_check_that_proves_nothing_is_unknown() {
        assert_eq!(verdict_on(Ok(())), REACHABLE);
        assert_eq!(
            verdict_on(Err(CodexQueueError::NoBinary)).fault(),
            Some(WakeFault::NoUsableCodex)
        );
        let after = std::time::Duration::from_secs(1);
        assert_eq!(
            verdict_on(Err(CodexQueueError::Timeout { after })),
            WakeVerdict::Unknown
        );
    }

    #[test]
    fn a_home_reached_through_a_symlink_is_the_same_home() {
        let dir = tempfile::TempDir::new().unwrap();
        let (real, link) = (dir.path().join("real"), dir.path().join("link"));
        std::fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();

        let same = DaemonHome::comparing(Some(&link), Some(&real));
        assert_eq!(same, DaemonHome::Same);
        let other = DaemonHome::comparing(Some(dir.path()), Some(&real));
        assert_eq!(other, DaemonHome::Other);
        assert_eq!(DaemonHome::comparing(None, Some(&real)), DaemonHome::Other);
    }

    /// The daemon sends its verdict as the label, so each must be distinct and decode.
    #[test]
    fn every_verdict_survives_the_wire() {
        use WakeVerdict::{Known, Unknown};
        // A new verdict stops this compiling until it has a place in the chain, and the
        // chain is what `ALL` has to equal. Left out of `ALL`, the CLI would not
        // understand a daemon that sends it.
        let next = |verdict: WakeVerdict| match verdict {
            Known(Reachability::Reachable) => Some(Known(Reachability::Fault(WakeFault::NoInbox))),
            Known(Reachability::Fault(fault)) => Some(match fault {
                WakeFault::NoInbox => Known(Reachability::Fault(WakeFault::NoUsableCodex)),
                WakeFault::NoUsableCodex => Known(Reachability::Fault(WakeFault::OtherCodexHome)),
                WakeFault::OtherCodexHome => Known(Reachability::Fault(WakeFault::OldBridge)),
                WakeFault::OldBridge => GONE,
            }),
            Known(Reachability::Gone) => Some(Known(Reachability::Unregistered)),
            Known(Reachability::Unregistered) => Some(Unknown),
            Unknown => None,
        };
        let every: Vec<_> = std::iter::successors(Some(REACHABLE), |v| next(*v)).collect();
        assert_eq!(every, WakeVerdict::ALL);
        for verdict in every {
            let json = serde_json::to_string(&verdict).unwrap();
            assert_eq!(
                serde_json::from_str::<WakeVerdict>(&json).unwrap(),
                verdict,
                "{json}"
            );
        }
        assert!(serde_json::from_str::<WakeVerdict>("\"banana\"").is_err());
    }
}

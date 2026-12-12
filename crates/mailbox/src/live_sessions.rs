//! Which sessions have a live process, across harnesses. The ONE liveness signal: the
//! startup reconcile, the TTL sweep and `mailbox agents` all read it, once per
//! operation.
//!
//! Each harness is asked its own way, and neither answer comes from a file's existence.
//! A Claude Code session is its registry entry's pid in the process table
//! ([`live_from`]); a Codex one is a lock its process holds ([`crate::codex_threads`]).

use std::collections::BTreeSet;

use tracing::warn;

use mailbox_protocol::{Harness, SessionId};

use crate::claude_registry::{ClaudeRegistry, live_from};
use crate::codex_threads::CodexThreads;
use crate::liveness::Liveness;

/// A point-in-time read of every harness's live sessions.
///
/// Each harness is unknown on its own: a machine where one's state cannot be read must
/// not have the other's sessions treated as unknown too, nor its own as dead.
#[derive(Debug, Clone, Default)]
pub struct LiveSessions {
    /// `None` when Claude Code's registry could not be read.
    claude: Option<BTreeSet<SessionId>>,
    codex: CodexThreads,
}

impl LiveSessions {
    /// Read the process's own environment's Claude Code and Codex state.
    pub fn read() -> Self {
        Self {
            claude: ClaudeRegistry::open()
                .inspect_err(|error| {
                    warn!(
                        %error,
                        "could not resolve Claude Code's sessions directory; whether its \
                         sessions are running is unknown"
                    );
                })
                .ok()
                .and_then(|registry| live_from(&registry)),
            codex: CodexThreads::open(),
        }
    }

    /// Combine reads already taken. `claude` is `None` when its registry was unreadable.
    pub fn new(claude: Option<BTreeSet<SessionId>>, codex: CodexThreads) -> Self {
        Self { claude, codex }
    }

    /// Exactly these Claude Code sessions are live, and nothing is known about Codex.
    pub fn of_claude(live: BTreeSet<SessionId>) -> Self {
        Self::new(Some(live), CodexThreads::default())
    }

    pub fn liveness(&self, session: &SessionId) -> Liveness {
        match session.harness() {
            Harness::Codex(thread) => self.codex.liveness(&thread),
            Harness::ClaudeCode => match &self.claude {
                None => Liveness::Unknown,
                Some(live) if live.contains(session) => Liveness::Live,
                Some(_) => Liveness::NotLive,
            },
        }
    }

    pub fn is_live(&self, session: &SessionId) -> bool {
        self.liveness(session) == Liveness::Live
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const THREAD: &str = "01a2690f-d5c4-7953-abe8-3bb2fff475a0";

    /// A Codex session is absent from Claude Code's registry, which must never read as
    /// "it ended": the sweep would drop a live session's watches.
    #[test]
    fn one_harness_says_nothing_about_the_others_sessions() {
        let claude = SessionId::new(THREAD);
        let codex = SessionId::new(format!("codex-{THREAD}"));
        let live = LiveSessions::of_claude(BTreeSet::from([claude.clone()]));

        assert_eq!(live.liveness(&claude), Liveness::Live);
        assert_eq!(live.liveness(&SessionId::new("another")), Liveness::NotLive);
        assert_eq!(live.liveness(&codex), Liveness::Unknown);
        assert_eq!(
            LiveSessions::default().liveness(&claude),
            Liveness::Unknown,
            "an unreadable registry is not an empty one"
        );
    }
}

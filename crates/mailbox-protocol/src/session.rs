//! The session identity shared by the bridge and the harness.
//!
//! `SessionId` lives here — not in the bridge's storage layer — because two
//! crates need the *same* branded type and the *same* filesystem encoding:
//!
//! - the bridge (`mailbox`) keys subscriptions, interests, and the per-session
//!   wake sentinel directory by it;
//! - the harness (`mailbox-harness`) reads it from the Claude Code hook payload.
//!
//! Every writer of a session's files MUST map an id to the same filename stem, or
//! the daemon and the hooks address different directories and the session is
//! silently unwakeable. A single shared [`SessionId::encode_filename`] guarantees
//! they agree by construction (there is no second copy of the rule to drift).

use serde::{Deserialize, Serialize};

/// What a Codex session's [`SessionId`] starts with; the rest is its thread id.
///
/// The harness is part of the id, so it is never inferred from what an id looks like
/// ([ADR-0038](../../../docs/adr/0038-codex-queue-is-the-codex-wake-wire.md)). Both
/// harnesses use bare UUIDs of their own, and a Claude Code id never starts with this.
const CODEX_PREFIX: &str = "codex-";

/// Identity of a Claude Code or Codex session that expresses interest in a topic or
/// watch. Sourced from the harness (hook `session_id`). A Claude Code id is stored as
/// Claude Code wrote it; a Codex one is `codex-<thread id>`, and [`SessionId::harness`]
/// tells them apart. Otherwise an opaque label. Branded so it cannot be swapped with a
/// `Topic` or any other string at a call site.
///
/// The inner string is private and minted only through [`SessionId::new`] — so a
/// call site cannot reach in and treat it as a bare `String`.
/// `#[serde(transparent)]` so on the wire a session id is just its bare string —
/// no envelope for a non-Rust peer to produce — while in Rust it stays branded.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionId(String);

impl SessionId {
    /// Wrap a session label coming from the harness. Accepts anything
    /// string-like so call sites need not pre-convert.
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// The id of the Codex session running `thread`.
    pub fn codex(thread: &CodexThreadId) -> Self {
        Self(format!("{CODEX_PREFIX}{}", thread.as_str()))
    }

    /// Which harness this session belongs to, and so how it is found and woken.
    ///
    /// Only a well-formed `codex-<thread id>` is Codex. Anything else is looked up in
    /// Claude Code's registry, where an id it never issued reads as unregistered.
    pub fn harness(&self) -> Harness {
        match self.0.strip_prefix(CODEX_PREFIX).map(CodexThreadId::parse) {
            Some(Ok(thread)) => Harness::Codex(thread),
            Some(Err(_)) | None => Harness::ClaudeCode,
        }
    }

    /// Borrow as a string slice (for binding into SQL, argv, or logs).
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Encode this session id into a filesystem-safe, collision-free file stem.
    ///
    /// The one authoritative rule shared by everything that names a session on
    /// disk — today the wake sentinel directory (`mailbox::sentinel`), written by
    /// the daemon and read by every hook. They must key identically, or the daemon
    /// bumps a file nobody is watching.
    ///
    /// Crucially the safe set excludes UPPERCASE ASCII letters: macOS's default
    /// APFS is case-INSENSITIVE, so `aB` and `Ab` would otherwise map to the same
    /// file. Encoding every non-lowercase byte as `%XX` (uppercase hex, whose only
    /// letters are `A`–`F` and never fold onto a lowercase safe char) keeps the
    /// map injective on BOTH case-sensitive and case-insensitive filesystems. The
    /// escape char `%` is itself encoded, so distinct inputs can never collide.
    pub fn encode_filename(&self) -> String {
        let mut out = String::with_capacity(self.0.len());
        for &byte in self.0.as_bytes() {
            // Safe set: lowercase letters, digits, and `. _ -`. Everything else —
            // including uppercase letters — is percent-encoded.
            if byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'.' | b'_' | b'-')
            {
                out.push(byte as char);
            } else {
                out.push('%');
                out.push_str(&format!("{byte:02X}"));
            }
        }
        out
    }
}

/// The harness a session runs in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Harness {
    ClaudeCode,
    /// Codex, with the thread id its CLI and lock files use.
    Codex(CodexThreadId),
}

/// A Codex thread id: a lowercase, hyphenated UUID, as Codex writes it.
///
/// Parsed rather than trusted because it becomes a file name
/// (`thread-writer-locks/<id>.lock`) and a `codex queue --thread` argument. Codex also
/// accepts a session *name* there, so an unparsed value could address another session.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CodexThreadId(String);

/// The value is not a Codex thread id.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{value:?} is not a Codex thread id (a lowercase UUID)")]
pub struct InvalidCodexThreadId {
    value: String,
}

impl CodexThreadId {
    pub fn parse(raw: &str) -> Result<Self, InvalidCodexThreadId> {
        let well_formed = raw.len() == 36
            && raw.bytes().enumerate().all(|(at, byte)| match at {
                8 | 13 | 18 | 23 => byte == b'-',
                _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
            });
        if well_formed {
            Ok(Self(raw.to_string()))
        } else {
            Err(InvalidCodexThreadId {
                value: raw.to_string(),
            })
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::{CodexThreadId, Harness, SessionId};

    const THREAD: &str = "01a2690f-d5c4-7953-abe8-3bb2fff475a0";

    /// The same UUID under the two harnesses is two different sessions.
    #[test]
    fn a_codex_session_is_never_the_claude_session_with_the_same_uuid() {
        let thread = CodexThreadId::parse(THREAD).unwrap();
        let codex = SessionId::codex(&thread);

        assert_eq!(codex.as_str(), format!("codex-{THREAD}"));
        assert_eq!(codex.harness(), Harness::Codex(thread));
        assert_eq!(SessionId::new(THREAD).harness(), Harness::ClaudeCode);
        assert_ne!(codex, SessionId::new(THREAD));
    }

    /// Storage and the wire hand back bare strings, so the harness must survive them.
    #[test]
    fn the_harness_survives_a_round_trip_through_a_string() {
        let codex = SessionId::codex(&CodexThreadId::parse(THREAD).unwrap());
        assert_eq!(SessionId::new(codex.as_str()).harness(), codex.harness());
    }

    /// A thread id becomes a path segment and an argument to `codex`.
    #[test]
    fn only_a_lowercase_uuid_is_a_codex_thread_id() {
        for bad in [
            "",
            "my-session-name",
            "../../etc/passwd",
            "01A2690F-D5C4-7953-ABE8-3BB2FFF475A0",
            "01a2690fd5c47953abe83bb2fff475a0",
            "01a2690f-d5c4-7953-abe8-3bb2fff475a0x",
            "--message-d5c4-7953-abe8-3bb2fff475a",
        ] {
            assert!(CodexThreadId::parse(bad).is_err(), "{bad:?}");
            assert_eq!(
                SessionId::new(format!("codex-{bad}")).harness(),
                Harness::ClaudeCode,
                "{bad:?}"
            );
        }
    }

    #[test]
    fn encodes_lowercase_safe_session_ids_unchanged() {
        // A lowercase-only id with the allowed punctuation passes through verbatim.
        assert_eq!(
            SessionId::new("abc-123_def.456").encode_filename(),
            "abc-123_def.456"
        );
    }

    #[test]
    fn encodes_uppercase_letters_for_case_insensitive_filesystems() {
        // Uppercase letters MUST be encoded: on case-insensitive APFS `aB` and
        // `Ab` would otherwise share one file and alias each other.
        assert_eq!(SessionId::new("aB").encode_filename(), "a%42");
        assert_eq!(SessionId::new("Ab").encode_filename(), "%41b");
        assert_ne!(
            SessionId::new("aB").encode_filename().to_ascii_lowercase(),
            SessionId::new("Ab").encode_filename().to_ascii_lowercase()
        );
    }

    #[test]
    fn encodes_unsafe_bytes_and_stays_collision_free() {
        // A slash cannot be allowed to create a subdirectory, and the escape char
        // itself must be encoded so distinct inputs never collide.
        assert_eq!(SessionId::new("a/b").encode_filename(), "a%2Fb");
        // The literal string "a%2Fb" must NOT encode to the same thing as "a/b".
        assert_eq!(SessionId::new("a%2Fb").encode_filename(), "a%252%46b");
        assert_ne!(
            SessionId::new("a/b").encode_filename(),
            SessionId::new("a%2Fb").encode_filename()
        );
    }

    #[test]
    fn session_serialises_transparently() {
        // A branded SessionId round-trips as its bare string (no envelope).
        let json = serde_json::to_string(&SessionId::new("plain-id")).unwrap();
        assert_eq!(json, "\"plain-id\"");
        let back: SessionId = serde_json::from_str(&json).unwrap();
        assert_eq!(back, SessionId::new("plain-id"));
    }
}

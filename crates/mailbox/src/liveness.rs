//! The answer to "is this session running?", shared by every harness's reader.
//! [`crate::live_sessions`] combines them.

/// Whether a session has a live process, **including not knowing**.
///
/// A third answer rather than `false`, because the callers that act on "not live" stop
/// watches and drop interests (ADR-0009).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Liveness {
    Live,
    NotLive,
    Unknown,
}

//! Which Codex sessions are running
//! ([ADR-0038](../../docs/adr/0038-codex-queue-is-the-codex-wake-wire.md)).
//!
//! The Codex process that has a thread open holds an advisory lock on
//! `$CODEX_HOME/thread-writer-locks/<thread id>.lock` for as long as it has it open.
//! The **lock** is the evidence, never the file: the kernel drops it when the process
//! dies, however it dies, while a `kill -9` leaves the file behind. So this asks the
//! same question of the kernel that `kill(pid, 0)` asks for a Claude Code session.
//!
//! The question is asked without taking the lock. Codex refuses to open a thread whose
//! lock is held ("This conversation is open in another app", 0.166.0), so even a momentary
//! `flock` here could make a session fail to start.

use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;

use tracing::{debug, warn};

use mailbox_harness::home::codex_home_in_use;
use mailbox_protocol::CodexThreadId;

use crate::liveness::Liveness;

const LOCKS_SUBDIR: &str = "thread-writer-locks";

/// A point-in-time read of one Codex home's thread locks. Never cached, like
/// [`crate::claude_registry::ClaudeRegistry`].
#[derive(Debug, Clone, Default)]
pub struct CodexThreads {
    /// `None` when the lock directory could not be read, so nothing is known.
    threads: Option<BTreeMap<CodexThreadId, Liveness>>,
}

impl CodexThreads {
    /// Read the home this process's environment names.
    pub fn open() -> Self {
        codex_home_in_use()
            .map(|home| Self::read_home(&home))
            .unwrap_or_default()
    }

    pub fn read_home(home: &Path) -> Self {
        let dir = home.join(LOCKS_SUBDIR);
        // All or nothing: a thread missing from half a listing would read as ended.
        let listing = std::fs::read_dir(&dir).and_then(Iterator::collect::<Result<Vec<_>, _>>);
        let entries = match listing {
            Ok(entries) => entries,
            // The ordinary state of a machine without Codex, so not a warning.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                debug!(dir = %dir.display(), "found no Codex thread locks directory");
                return Self::default();
            }
            Err(error) => {
                warn!(
                    dir = %dir.display(),
                    %error,
                    "could not read Codex's thread locks; no Codex session can be proven live"
                );
                return Self::default();
            }
        };
        let threads = entries
            .into_iter()
            .filter_map(|entry| {
                let path = entry.path();
                // Skips Codex's own `.coordination.lock`.
                let stem = path.file_name()?.to_str()?.strip_suffix(".lock")?;
                let thread = CodexThreadId::parse(stem).ok()?;
                let liveness = lock_liveness(&path);
                Some((thread, liveness))
            })
            .collect();
        Self {
            threads: Some(threads),
        }
    }

    /// A readable home in which exactly these threads are open.
    pub fn of_running(threads: impl IntoIterator<Item = CodexThreadId>) -> Self {
        let live = |thread| (thread, Liveness::Live);
        Self {
            threads: Some(threads.into_iter().map(live).collect()),
        }
    }

    /// Whether a process has `thread` open. No lock file means no: Codex creates it
    /// when it opens the thread and removes it on a clean exit.
    pub fn liveness(&self, thread: &CodexThreadId) -> Liveness {
        match &self.threads {
            None => Liveness::Unknown,
            Some(threads) => threads.get(thread).copied().unwrap_or(Liveness::NotLive),
        }
    }

    /// Every thread with a lock file, held or left behind.
    pub fn threads(&self) -> impl Iterator<Item = &CodexThreadId> {
        self.threads.iter().flat_map(BTreeMap::keys)
    }
}

fn lock_liveness(path: &Path) -> Liveness {
    let held = File::open(path).and_then(|file| is_locked(&file));
    match held {
        Ok(true) => Liveness::Live,
        Ok(false) => Liveness::NotLive,
        // Codex removed it between the listing and here: the thread was closed.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Liveness::NotLive,
        Err(error) => {
            warn!(
                lock = %path.display(),
                %error,
                "could not query a Codex thread lock; that session's liveness is unknown"
            );
            Liveness::Unknown
        }
    }
}

/// Whether any process holds a lock on `file`, asked without acquiring one.
///
/// macOS keeps `flock` and `fcntl` locks in one table, so `F_GETLK` reports a `flock`
/// (measured; the holder's pid comes back as -1).
#[cfg(target_os = "macos")]
fn is_locked(file: &File) -> std::io::Result<bool> {
    use nix::fcntl::{FcntlArg, fcntl};
    use nix::libc;

    let mut query = libc::flock {
        l_start: 0,
        l_len: 0,
        l_pid: 0,
        l_type: libc::F_WRLCK,
        l_whence: libc::SEEK_SET as libc::c_short,
    };
    fcntl(file, FcntlArg::F_GETLK(&mut query)).map_err(std::io::Error::from)?;
    Ok(query.l_type != libc::F_UNLCK)
}

/// Whether any process holds a lock on `file`, asked without acquiring one.
///
/// Linux keeps `flock` locks apart from `fcntl` ones, so `F_GETLK` cannot see them and
/// `/proc/locks` is the only way to ask without locking.
#[cfg(not(target_os = "macos"))]
fn is_locked(file: &File) -> std::io::Result<bool> {
    use std::os::unix::fs::MetadataExt;

    let inode = file.metadata()?.ino();
    let table = std::fs::read_to_string("/proc/locks")?;
    Ok(flock_held_on(&table, inode))
}

/// Whether `/proc/locks` text lists a held `flock` on `inode`.
///
/// ```text
/// 1: FLOCK  ADVISORY  WRITE 4242 fd:01:1311768 0 EOF
/// 1: -> FLOCK  ADVISORY  WRITE 4243 fd:01:1311768 0 EOF     (waiting, not holding)
/// ```
///
/// Matched on the inode alone. The device beside it is the superblock's, and a filesystem
/// may report another one to `stat` (btrfs does, for subvolumes; not tested here).
/// Comparing them would then call a live session dead. Two files that share an inode
/// number across filesystems cost at most a stale turn.
#[cfg(any(test, not(target_os = "macos")))]
fn flock_held_on(table: &str, inode: u64) -> bool {
    table.lines().any(|line| {
        let fields: Vec<&str> = line.split_whitespace().collect();
        fields.get(1) == Some(&"FLOCK")
            && fields
                .get(5)
                .and_then(|id| id.rsplit(':').next())
                .and_then(|id| id.parse::<u64>().ok())
                == Some(inode)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const THREAD: &str = "01a2690f-d5c4-7953-abe8-3bb2fff475a0";

    fn thread() -> CodexThreadId {
        CodexThreadId::parse(THREAD).unwrap()
    }

    /// A Codex home with one lock file in it, and the open file.
    fn home_with_lock_file() -> (tempfile::TempDir, File) {
        let home = tempfile::TempDir::new().unwrap();
        let dir = home.path().join(LOCKS_SUBDIR);
        std::fs::create_dir(&dir).unwrap();
        let file = File::create(dir.join(format!("{THREAD}.lock"))).unwrap();
        (home, file)
    }

    /// The lock decides, not the file: a killed Codex leaves the file behind.
    #[test]
    fn a_thread_is_live_exactly_while_its_lock_is_held() {
        let (home, file) = home_with_lock_file();

        assert_eq!(
            CodexThreads::read_home(home.path()).liveness(&thread()),
            Liveness::NotLive,
            "a lock file nobody holds is a dead session"
        );

        file.try_lock().unwrap();
        assert_eq!(
            CodexThreads::read_home(home.path()).liveness(&thread()),
            Liveness::Live
        );

        file.unlock().unwrap();
        assert_eq!(
            CodexThreads::read_home(home.path()).liveness(&thread()),
            Liveness::NotLive
        );
    }

    /// If the query took the lock, a Codex session opening that thread at the same
    /// moment would be refused.
    #[test]
    fn asking_does_not_take_the_lock() {
        let (home, file) = home_with_lock_file();
        let _threads = CodexThreads::read_home(home.path());
        file.try_lock().expect("the lock is still free to take");
    }

    #[test]
    fn a_thread_with_no_lock_file_is_not_live_but_no_directory_is_unknown() {
        let home = tempfile::TempDir::new().unwrap();
        assert_eq!(
            CodexThreads::read_home(home.path()).liveness(&thread()),
            Liveness::Unknown,
            "no directory says nothing about any session"
        );

        std::fs::create_dir(home.path().join(LOCKS_SUBDIR)).unwrap();
        assert_eq!(
            CodexThreads::read_home(home.path()).liveness(&thread()),
            Liveness::NotLive
        );
    }

    #[test]
    fn files_that_are_not_thread_locks_are_ignored() {
        let (home, _file) = home_with_lock_file();
        let dir = home.path().join(LOCKS_SUBDIR);
        std::fs::write(dir.join(".coordination.lock"), b"").unwrap();
        std::fs::write(dir.join("notes.txt"), b"").unwrap();

        let threads = CodexThreads::read_home(home.path());
        assert_eq!(threads.threads().collect::<Vec<_>>(), vec![&thread()]);
    }

    #[test]
    fn proc_locks_counts_holders_and_not_waiters() {
        let table = "\
1: POSIX  ADVISORY  WRITE 10 fd:01:111 0 EOF
2: FLOCK  ADVISORY  WRITE 11 fd:01:222 0 EOF
2: -> FLOCK  ADVISORY  WRITE 12 fd:01:333 0 EOF
";
        assert!(flock_held_on(table, 222));
        assert!(!flock_held_on(table, 111), "a POSIX lock is not Codex's");
        assert!(!flock_held_on(table, 333), "a waiter holds nothing");
        assert!(!flock_held_on(table, 22), "inodes match whole");
        assert!(!flock_held_on("", 222));
    }
}

//! Waking Codex sessions without holding up whoever published
//! ([ADR-0038](../../docs/adr/0038-codex-queue-is-the-codex-wake-wire.md)).
//!
//! A Codex wake is a subprocess, which can hang. A publish must not wait for one: an
//! adapter's events are stored one at a time, and its unread output is dropped a few
//! seconds after it exits, so a stuck `codex` would cost events and not just wakes. So a
//! publish only says that a session has mail, and each session is woken by a task of its
//! own. This is not another hop: it is the same process.
//!
//! What a wake says is read from the store when its turn comes, not when the event was
//! published. A session that has read its mail by then is not woken, and a wake that is
//! still waiting already covers anything published since. So there is at most one wake
//! waiting per session, however long `codex` is stuck.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Semaphore, watch};
use tracing::{debug, error, info, warn};

use mailbox_protocol::CodexThreadId;

use crate::codex_queue::{CodexCli, CodexQueueError};
use crate::codex_threads::CodexThreads;
use crate::liveness::Liveness;
use crate::reminder::{SUBJECTS_PER_TOPIC, Wake};
use crate::storage::{SessionId, Storage, StorageError, SubjectBudget};

/// `codex` processes running at once.
const MAX_PROCESSES: usize = 8;

/// How one Codex session's wake ended.
#[derive(Debug)]
enum Outcome {
    /// Queued for a session that is running. It takes a turn once it is idle.
    Delivered,

    /// Queued for a session that may have ended: whether it is running could not be read,
    /// and `codex queue` succeeds either way. A stale turn in a dead session is the
    /// cheaper mistake than a live one never told.
    Unproven,

    /// It had nothing unread any more.
    NothingUnread,

    /// No process has the session open. Nothing is sent: `codex queue` would accept it
    /// and report success, and the message would cost a stale turn whenever the session
    /// is next resumed.
    NotRunning,

    /// The event stays durable and surfaces on the session's next `read`.
    Failed(WakeError),
}

#[derive(Debug, thiserror::Error)]
enum WakeError {
    #[error("could not read its unread mail: {0}")]
    Unread(#[from] StorageError),
    #[error(transparent)]
    Queue(#[from] CodexQueueError),
}

/// Where a session's wake has got to. A session that owes nothing has none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Progress {
    /// Its mail has not been read yet, so it covers whatever is published meanwhile.
    Waiting,
    Started,
    /// Started, and something was published since. Another follows it.
    StartedAndOwedAnother,
}

type FindCodex = dyn Fn() -> Result<CodexCli, CodexQueueError> + Send + Sync;

/// Cheap to clone. Every clone is the same set of sessions.
#[derive(Clone)]
pub struct CodexWakes(Arc<Shared>);

struct Shared {
    storage: Storage,
    home: Option<PathBuf>,
    find: Box<FindCodex>,
    processes: Semaphore,
    progress: watch::Sender<BTreeMap<CodexThreadId, Progress>>,
}

impl std::fmt::Debug for CodexWakes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CodexWakes")
            .field("home", &self.0.home)
            .field("progress", &*self.0.progress.borrow())
            .finish_non_exhaustive()
    }
}

impl CodexWakes {
    /// Wakes the Codex sessions of `home`. With no home, every wake fails and says so.
    pub fn new(storage: Storage, home: Option<PathBuf>) -> Self {
        let codex_home = home.clone();
        Self::with_codex(storage, home, move || CodexCli::find(codex_home.as_deref()))
    }

    fn with_codex(
        storage: Storage,
        home: Option<PathBuf>,
        find: impl Fn() -> Result<CodexCli, CodexQueueError> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(Shared {
            storage,
            home,
            find: Box::new(find),
            processes: Semaphore::new(MAX_PROCESSES),
            progress: watch::Sender::default(),
        }))
    }

    /// Wake `thread` for mail that is already stored. Returns at once; the outcome is
    /// logged. Needs a Tokio runtime.
    pub fn wake(&self, thread: CodexThreadId) {
        let mut idle = false;
        self.0.progress.send_modify(|progress| {
            progress
                .entry(thread.clone())
                .and_modify(|wake| match wake {
                    Progress::Waiting | Progress::StartedAndOwedAnother => {}
                    Progress::Started => *wake = Progress::StartedAndOwedAnother,
                })
                .or_insert_with(|| {
                    idle = true;
                    Progress::Waiting
                });
        });
        if idle {
            tokio::spawn(self.clone().run(thread));
        }
    }

    /// Wait for every wake in progress, for at most `grace`.
    pub async fn drain(&self, grace: Duration) {
        let mut progress = self.0.progress.subscribe();
        let drained = tokio::time::timeout(grace, progress.wait_for(BTreeMap::is_empty))
            .await
            .is_ok();
        if !drained {
            let sessions: Vec<_> = progress.borrow().keys().map(SessionId::codex).collect();
            warn!(
                ?sessions,
                ?grace,
                "stopped before `codex` had taken these sessions' wakes; their mail is \
                 durable and surfaces on their next read"
            );
        }
    }

    /// Wake `thread` until nothing has been published since the last wake.
    async fn run(self, thread: CodexThreadId) {
        let session = SessionId::codex(&thread);
        loop {
            let permit = self.0.processes.acquire().await;
            self.0.progress.send_modify(|progress| {
                progress.insert(thread.clone(), Progress::Started);
            });
            // A task of its own, so a panic cannot leave the session marked as being woken
            // for good.
            let wakes = self.clone();
            let (to, mail_of) = (thread.clone(), session.clone());
            match tokio::spawn(async move { wakes.wake_one(&to, mail_of).await }).await {
                Ok(outcome) => log(&session, outcome),
                Err(error) if error.is_panic() => {
                    error!(session = session.as_str(), %error, "a Codex wake panicked");
                }
                // The daemon is stopping, and `drain` has said so.
                Err(_cancelled) => return,
            }
            drop(permit);

            let mut owed = false;
            self.0.progress.send_modify(|progress| {
                owed = progress.remove(&thread) == Some(Progress::StartedAndOwedAnother);
                if owed {
                    progress.insert(thread.clone(), Progress::Waiting);
                }
            });
            if !owed {
                return;
            }
        }
    }

    async fn wake_one(&self, thread: &CodexThreadId, session: SessionId) -> Outcome {
        let subjects = SubjectBudget::Newest(SUBJECTS_PER_TOPIC);
        let mail = match self.0.storage.unread_digest(session, subjects).await {
            Ok(mail) => mail,
            Err(error) => return Outcome::Failed(error.into()),
        };
        let Some(wake) = Wake::of(&mail) else {
            return Outcome::NothingUnread;
        };
        let threads = match &self.0.home {
            Some(home) => CodexThreads::read_home(home),
            None => CodexThreads::default(),
        };
        let if_queued = match threads.liveness(thread) {
            Liveness::NotLive => return Outcome::NotRunning,
            Liveness::Live => Outcome::Delivered,
            Liveness::Unknown => Outcome::Unproven,
        };
        let queued = match (self.0.find)() {
            Ok(codex) => codex.queue(thread, &wake.render()).await,
            Err(error) => Err(error),
        };
        match queued {
            Ok(()) => if_queued,
            Err(error) => Outcome::Failed(error.into()),
        }
    }
}

fn log(session: &SessionId, outcome: Outcome) {
    let session = session.as_str();
    match outcome {
        Outcome::Delivered => info!(session, "woke a Codex session"),
        Outcome::NothingUnread => debug!(
            session,
            "did not wake a Codex session: it has read its mail"
        ),
        Outcome::Unproven => warn!(
            session,
            "queued a wake for a Codex session without knowing whether it is running; if it \
             has ended, the wake runs when it is next resumed"
        ),
        // Sessions end, so this is not a warning.
        Outcome::NotRunning => info!(
            session,
            "no process has a subscriber's Codex session open in the daemon's CODEX_HOME, so \
             it was not woken; the mail is durable and surfaces on its next read"
        ),
        Outcome::Failed(error) => warn!(
            session,
            %error,
            "could not wake a Codex session; the mail is durable and surfaces on its next read"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::Bus;
    use crate::codex_queue::tests::{fake, thread};
    use crate::storage::StorageConfig;
    use mailbox_protocol::{AdapterId, Timestamp, Topic};
    use std::fs::File;
    use std::time::Instant;

    fn other_thread() -> CodexThreadId {
        CodexThreadId::parse("01a2690f-d5c4-7953-abe8-000000000002").unwrap()
    }

    fn topic() -> Topic {
        Topic::parse("t.a").unwrap()
    }

    /// A store with both threads subscribed to [`topic`], and a Codex home.
    struct Fixture {
        dir: tempfile::TempDir,
        storage: Storage,
        bus: Bus,
    }

    impl Fixture {
        async fn new() -> Self {
            let dir = tempfile::TempDir::new().unwrap();
            let storage = Storage::open(StorageConfig::at(dir.path().join("mailbox.db")))
                .await
                .unwrap();
            let bus = Bus::new(storage.clone());
            for thread in [thread(), other_thread()] {
                let session = SessionId::codex(&thread);
                bus.subscribe(session, &[topic()]).await.unwrap();
            }
            std::fs::create_dir_all(dir.path().join("thread-writer-locks")).unwrap();
            Self { dir, storage, bus }
        }

        /// Wakes through a `codex` that runs `script`.
        fn wakes(&self, script: &str) -> CodexWakes {
            let cli = fake(self.dir.path(), script);
            let home = Some(self.dir.path().to_path_buf());
            CodexWakes::with_codex(self.storage.clone(), home, move || Ok(cli.clone()))
        }

        /// `thread` is running for as long as the result lives.
        fn open(&self, thread: &CodexThreadId) -> File {
            let lock = format!("thread-writer-locks/{}.lock", thread.as_str());
            let lock = File::create(self.dir.path().join(lock)).unwrap();
            lock.try_lock().unwrap();
            lock
        }

        async fn publish(&self) {
            let body = serde_json::json!({});
            self.bus
                .publish(
                    topic(),
                    AdapterId("test".to_string()),
                    Timestamp(1),
                    body,
                    None,
                )
                .await
                .unwrap();
        }

        fn read(&self, name: &str) -> String {
            std::fs::read_to_string(self.dir.path().join(name)).unwrap_or_default()
        }
    }

    async fn eventually(what: &str, check: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !check() {
            assert!(Instant::now() < deadline, "never happened: {what}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Whether a wake is sent, and what it counts as, for each thing we can know.
    #[tokio::test]
    async fn only_a_session_with_mail_that_has_not_ended_is_woken() {
        let fixture = Fixture::new().await;
        let mut wakes = fixture.wakes(r#"echo x >> "$HERE/queued""#);
        let session = SessionId::codex(&thread());

        let running = fixture.open(&thread());
        let outcome = wakes.wake_one(&thread(), session.clone()).await;
        assert!(matches!(outcome, Outcome::NothingUnread), "{outcome:?}");

        fixture.publish().await;
        let outcome = wakes.wake_one(&thread(), session.clone()).await;
        assert!(matches!(outcome, Outcome::Delivered), "{outcome:?}");

        // Not just dropped: a process another test is starting may share the file.
        running.unlock().unwrap();
        let outcome = wakes.wake_one(&thread(), session.clone()).await;
        assert!(matches!(outcome, Outcome::NotRunning), "{outcome:?}");
        assert_eq!(fixture.read("queued"), "x\n");

        Arc::get_mut(&mut wakes.0).unwrap().home = None;
        let outcome = wakes.wake_one(&thread(), session).await;
        assert!(matches!(outcome, Outcome::Unproven), "{outcome:?}");
        assert_eq!(fixture.read("queued"), "x\nx\n");
    }

    #[tokio::test]
    async fn no_codex_is_a_failed_wake() {
        let fixture = Fixture::new().await;
        fixture.publish().await;
        let _running = fixture.open(&thread());
        let home = Some(fixture.dir.path().to_path_buf());
        let wakes = CodexWakes::with_codex(fixture.storage.clone(), home, || {
            Err(CodexQueueError::NoBinary)
        });

        let session = SessionId::codex(&thread());
        let outcome = wakes.wake_one(&thread(), session).await;
        assert!(matches!(outcome, Outcome::Failed(_)), "{outcome:?}");
    }

    /// A wake per event would be a turn per event once a stuck `codex` recovers, most of
    /// them about mail already read.
    #[tokio::test]
    async fn events_that_arrive_during_a_wake_share_the_next_one() {
        let fixture = Fixture::new().await;
        let _running = fixture.open(&thread());
        let wakes = fixture
            .wakes(r#"echo "$5" >> "$HERE/queued"; until [ -e "$HERE/go" ]; do sleep 0.05; done"#);
        fixture.publish().await;
        wakes.wake(thread());
        eventually("the first wake started", || {
            !fixture.read("queued").is_empty()
        })
        .await;

        for _ in 0..3 {
            fixture.publish().await;
            wakes.wake(thread());
        }
        std::fs::write(fixture.dir.path().join("go"), "").unwrap();
        wakes.drain(Duration::from_secs(10)).await;

        let queued = fixture.read("queued");
        let first_lines: Vec<_> = queued
            .lines()
            .filter(|line| line.starts_with("[agent-mailbox]"))
            .collect();
        assert_eq!(first_lines.len(), 2, "{queued}");
        assert!(first_lines[0].contains("one new message"), "{queued}");
        assert!(first_lines[1].contains("4 new messages"), "{queued}");
    }

    #[tokio::test]
    async fn mail_read_while_its_wake_waited_wakes_nobody() {
        let fixture = Fixture::new().await;
        let _running = fixture.open(&thread());
        let wakes = fixture
            .wakes(r#"echo x >> "$HERE/queued"; until [ -e "$HERE/go" ]; do sleep 0.05; done"#);
        fixture.publish().await;
        wakes.wake(thread());
        eventually("the first wake started", || {
            !fixture.read("queued").is_empty()
        })
        .await;
        fixture.publish().await;
        wakes.wake(thread());

        let session = SessionId::codex(&thread());
        fixture.bus.read(session, None).await.unwrap();
        std::fs::write(fixture.dir.path().join("go"), "").unwrap();
        wakes.drain(Duration::from_secs(10)).await;

        assert_eq!(fixture.read("queued"), "x\n");
    }

    /// Neither the publisher nor another session waits for a `codex` that hangs.
    #[tokio::test]
    async fn a_stuck_codex_holds_up_nobody_else() {
        let fixture = Fixture::new().await;
        let _running = (fixture.open(&thread()), fixture.open(&other_thread()));
        let wakes = fixture.wakes(&format!(
            r#"[ "$3" = {} ] && exec sleep 60; echo "$3" >> "$HERE/queued""#,
            thread().as_str()
        ));
        fixture.publish().await;

        let started = Instant::now();
        wakes.wake(thread());
        wakes.wake(other_thread());
        eventually("the other session was woken", || {
            fixture.read("queued") == format!("{}\n", other_thread().as_str())
        })
        .await;
        assert!(started.elapsed() < Duration::from_secs(4), "held up");

        let drain = Instant::now();
        wakes.drain(Duration::from_millis(100)).await;
        assert!(drain.elapsed() < Duration::from_secs(3), "drain gave up");
    }

    /// A session left marked as being woken would never be woken again.
    #[tokio::test]
    async fn a_panic_costs_one_wake_and_not_the_session() {
        let fixture = Fixture::new().await;
        fixture.publish().await;
        let _running = fixture.open(&thread());
        let cli = fake(fixture.dir.path(), r#"echo x >> "$HERE/queued""#);
        let panicked = std::sync::atomic::AtomicBool::new(false);
        let home = Some(fixture.dir.path().to_path_buf());
        let wakes = CodexWakes::with_codex(fixture.storage.clone(), home, move || {
            if !panicked.swap(true, std::sync::atomic::Ordering::SeqCst) {
                panic!("the first lookup panics");
            }
            Ok(cli.clone())
        });

        for _ in 0..2 {
            wakes.wake(thread());
            wakes.drain(Duration::from_secs(10)).await;
        }
        assert_eq!(fixture.read("queued"), "x\n");
    }
}

//! The queue of Codex wakes ([ADR-0038](../../docs/adr/0038-codex-queue-is-the-codex-wake-wire.md)).
//!
//! A Codex wake is a subprocess, which can hang. A publish must not wait for one: an
//! adapter's events are stored one at a time, and its unread output is dropped a few
//! seconds after it exits, so a stuck `codex` would cost events and not just wakes. So
//! the publish hands its wakes over here and returns.
//!
//! One task takes the batches in order, so a session hears about events in the order they
//! were published. This is not another hop: it is the same process, and every wake handed
//! over ends in a log line.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::JoinSet;
use tracing::{error, warn};

use mailbox_protocol::{CodexThreadId, Topic};

use crate::codex_queue::{CodexCli, CodexQueueError};
use crate::codex_threads::CodexThreads;
use crate::liveness::Liveness;
use crate::reminder::Wake;
use crate::storage::{SessionDigest, SessionId};
use crate::wake::{Tally, WakeOutcome};

/// Batches waiting behind a stuck `codex` before new ones are given up on.
const MAX_WAITING: usize = 256;

/// `codex` processes running at once.
const MAX_PROCESSES: usize = 8;

type FindCodex = dyn Fn() -> Result<CodexCli, CodexQueueError> + Send + Sync;

/// One publish's Codex wakes, with the tally of the ones already done.
#[derive(Debug)]
pub(crate) struct Batch {
    pub topic: Topic,
    pub wakes: Vec<(CodexThreadId, SessionDigest)>,
    pub tally: Tally,
}

#[derive(Debug)]
enum Job {
    Wake(Batch),
    /// Answered once everything before it is done.
    Drain(oneshot::Sender<()>),
}

/// The sending end. Cheap to clone; every clone feeds the one task.
#[derive(Debug, Clone)]
pub(crate) struct CodexWakes {
    jobs: mpsc::Sender<Job>,
}

impl CodexWakes {
    /// Start the task that wakes the Codex sessions of `home`. With no home, every wake
    /// fails and says so.
    pub fn start(home: Option<PathBuf>) -> Self {
        let codex_home = home.clone();
        Self::start_with(
            home,
            Arc::new(move || CodexCli::find(codex_home.as_deref())),
        )
    }

    fn start_with(home: Option<PathBuf>, find: Arc<FindCodex>) -> Self {
        let (jobs, mut waiting) = mpsc::channel(MAX_WAITING);
        tokio::spawn(async move {
            while let Some(job) = waiting.recv().await {
                match job {
                    Job::Wake(batch) => wake(batch, home.as_ref(), &find).await,
                    // The asker may have stopped waiting.
                    Job::Drain(done) => drop(done.send(())),
                }
            }
        });
        Self { jobs }
    }

    /// Hand over one publish's wakes. Never waits.
    pub fn submit(&self, batch: Batch) {
        if let Err(refused) = self.jobs.try_send(Job::Wake(batch))
            && let Job::Wake(mut batch) = refused.into_inner()
        {
            batch.tally.failed += batch.wakes.len();
            let sessions: Vec<_> = batch
                .wakes
                .iter()
                .map(|(_, m)| m.session().as_str())
                .collect();
            error!(
                ?sessions,
                waiting = MAX_WAITING,
                "gave up on a publish's Codex wakes: too many are already waiting for `codex`"
            );
            batch.tally.log(&batch.topic);
        }
    }

    /// Wait for every wake handed over so far, for at most `grace`.
    pub async fn drain(&self, grace: Duration) {
        let (done, finished) = oneshot::channel();
        let drained = async {
            if self.jobs.send(Job::Drain(done)).await.is_ok() {
                let _ = finished.await;
            }
        };
        if tokio::time::timeout(grace, drained).await.is_err() {
            warn!(
                ?grace,
                waiting = self.jobs.max_capacity() - self.jobs.capacity(),
                "stopped with Codex wakes still waiting for `codex`; those sessions were not \
                 woken (their mail is durable and surfaces on their next read)"
            );
        }
    }
}

async fn wake(batch: Batch, home: Option<&PathBuf>, find: &Arc<FindCodex>) {
    let Batch {
        topic,
        wakes,
        mut tally,
    } = batch;
    // Read here and not when the event was published, so it is as fresh as it can be.
    let threads = home
        .map(|home| CodexThreads::read_home(home))
        .unwrap_or_default();
    let running = Arc::new(Semaphore::new(MAX_PROCESSES));
    let mut outcomes = JoinSet::new();
    let mut sessions = std::collections::HashMap::new();

    for (thread, mail) in wakes {
        let liveness = threads.liveness(&thread);
        let session = mail.session().clone();
        let (find, running) = (find.clone(), running.clone());
        let task = outcomes.spawn(async move {
            let _permit = running.acquire().await;
            wake_one(&thread, &mail, liveness, find.as_ref()).await
        });
        sessions.insert(task.id(), session);
    }
    while let Some(ended) = outcomes.join_next_with_id().await {
        let (id, outcome) = match ended {
            Ok((id, outcome)) => (id, Ok(outcome)),
            Err(panicked) => (panicked.id(), Err(panicked)),
        };
        let session: &SessionId = &sessions[&id];
        match outcome {
            Ok(outcome) => tally.record(session, outcome),
            Err(error) => {
                tally.failed += 1;
                error!(session = session.as_str(), %error, "a Codex wake panicked");
            }
        }
    }
    tally.log(&topic);
}

/// Wake one Codex session, unless it has nothing unread or is not running.
///
/// When it is unknown whether it is running, the wake is sent: a stale turn in a dead
/// session is the cheaper mistake than a live one never told.
async fn wake_one(
    thread: &CodexThreadId,
    mail: &SessionDigest,
    liveness: Liveness,
    find: &FindCodex,
) -> WakeOutcome {
    let Some(wake) = Wake::of(mail) else {
        return WakeOutcome::NothingUnread;
    };
    if liveness == Liveness::NotLive {
        return WakeOutcome::NotRunning;
    }
    let queued = match find() {
        Ok(codex) => codex.queue(thread, &wake.render()).await,
        Err(error) => Err(error),
    };
    match (queued, liveness) {
        (Ok(()), Liveness::Live) => WakeOutcome::Delivered,
        (Ok(()), _) => WakeOutcome::Unproven,
        (Err(error), _) => WakeOutcome::Failed {
            error: error.into(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codex_queue::tests::{fake, thread};
    use crate::storage::TopicDigest;
    use std::path::Path;
    use std::time::Instant;

    fn other_thread() -> CodexThreadId {
        CodexThreadId::parse("01a2690f-d5c4-7953-abe8-000000000002").unwrap()
    }

    fn mail(thread: &CodexThreadId, unread: u64) -> SessionDigest {
        let topics = std::num::NonZeroU64::new(unread).map(|unread| TopicDigest {
            topic: Topic::parse("t.a").unwrap(),
            unread,
            subjects: vec![],
        });
        SessionDigest::for_test(SessionId::codex(thread), topics.into_iter().collect())
    }

    fn batch(threads: &[CodexThreadId]) -> Batch {
        Batch {
            topic: Topic::parse("t.a").unwrap(),
            wakes: threads.iter().map(|t| (t.clone(), mail(t, 1))).collect(),
            tally: Tally::default(),
        }
    }

    fn queued(dir: &Path) -> String {
        std::fs::read_to_string(dir.join("queued")).unwrap_or_default()
    }

    /// Whether a wake is sent, and what it counts as, for each thing we can know.
    #[tokio::test]
    async fn only_a_session_known_to_have_ended_is_left_alone() {
        let dir = tempfile::TempDir::new().unwrap();
        let cli = fake(dir.path(), r#"echo x >> "$HERE/queued""#);
        let find = move || Ok(cli.clone());
        let wake = |liveness, unread| {
            let mail = mail(&thread(), unread);
            let find = &find;
            async move { wake_one(&thread(), &mail, liveness, find).await }
        };

        let outcome = wake(Liveness::NotLive, 1).await;
        assert!(matches!(outcome, WakeOutcome::NotRunning), "{outcome:?}");
        let outcome = wake(Liveness::Live, 0).await;
        assert!(matches!(outcome, WakeOutcome::NothingUnread), "{outcome:?}");
        assert_eq!(queued(dir.path()), "");

        let outcome = wake(Liveness::Live, 1).await;
        assert!(matches!(outcome, WakeOutcome::Delivered), "{outcome:?}");
        let outcome = wake(Liveness::Unknown, 1).await;
        assert!(matches!(outcome, WakeOutcome::Unproven), "{outcome:?}");
        assert_eq!(queued(dir.path()), "x\nx\n");
    }

    #[tokio::test]
    async fn no_codex_is_a_failed_wake() {
        let find = || Err(CodexQueueError::NoBinary);
        let outcome = wake_one(&thread(), &mail(&thread(), 1), Liveness::Live, &find).await;
        assert!(matches!(outcome, WakeOutcome::Failed { .. }), "{outcome:?}");
    }

    /// The reason this queue exists: whoever publishes does not wait for a stuck `codex`,
    /// and neither do the other sessions woken by the same event.
    #[tokio::test]
    async fn a_stuck_codex_holds_up_neither_the_publisher_nor_the_other_sessions() {
        let dir = tempfile::TempDir::new().unwrap();
        let stuck = thread();
        let cli = fake(
            dir.path(),
            &format!(
                r#"[ "$3" = {} ] && exec sleep 60; echo "$3" >> "$HERE/queued""#,
                stuck.as_str()
            ),
        );
        let wakes = CodexWakes::start_with(None, Arc::new(move || Ok(cli.clone())));

        let started = Instant::now();
        wakes.submit(batch(&[stuck, other_thread()]));
        assert!(started.elapsed() < Duration::from_secs(1));

        while queued(dir.path()) != format!("{}\n", other_thread().as_str()) {
            assert!(started.elapsed() < Duration::from_secs(4), "held up");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn wakes_go_out_in_the_order_they_were_published_and_drain_waits_for_them() {
        let dir = tempfile::TempDir::new().unwrap();
        // The first is the slowest, so anything but waiting for it would reorder them.
        let cli = fake(
            dir.path(),
            r#"[ -e "$HERE/queued" ] || sleep 0.5; echo "$3" >> "$HERE/queued""#,
        );
        let wakes = CodexWakes::start_with(None, Arc::new(move || Ok(cli.clone())));

        wakes.submit(batch(&[thread()]));
        wakes.submit(batch(&[other_thread()]));
        wakes.drain(Duration::from_secs(10)).await;

        assert_eq!(
            queued(dir.path()),
            format!("{}\n{}\n", thread().as_str(), other_thread().as_str())
        );
    }

    #[tokio::test]
    async fn drain_gives_up_on_a_stuck_codex() {
        let dir = tempfile::TempDir::new().unwrap();
        let cli = fake(dir.path(), "exec sleep 60");
        let wakes = CodexWakes::start_with(None, Arc::new(move || Ok(cli.clone())));
        wakes.submit(batch(&[thread()]));

        let started = Instant::now();
        wakes.drain(Duration::from_millis(200)).await;
        assert!(started.elapsed() < Duration::from_secs(3));
    }
}

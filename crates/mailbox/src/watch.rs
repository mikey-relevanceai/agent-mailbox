//! Watch orchestration: the business layer behind `mailbox watch/unwatch/status`.
//!
//! # Why this is a library module, not inline in the CLI
//!
//! Recording a watch is three coordinated steps — record the watch row
//! ([`Storage::upsert_watch`]), attach this session's refcounted interest
//! ([`Storage::add_interest`]), and subscribe the session to the PR topic so it
//! actually receives events and can be woken. Keeping that orchestration here
//! (rather than in the `mailbox` binary's socket handler) makes it unit-testable
//! in isolation and gives **card 08** (adapter process supervision) a direct
//! entry point: supervision hangs off the same interest refcount this module
//! maintains, so it will call `record`/`drop_interest` here rather than
//! re-deriving the logic.
//!
//! # card-06 ↔ card-08 boundary (now closed)
//!
//! Card 06 recorded intent only. **Card 08** makes [`record`] drive the
//! [`Supervisor`]: after attaching interest it calls
//! [`Supervisor::ensure_running`], which (given a resolvable adapter) spawns the
//! poller and marks the watch [`WatchState::Running`] with its child pid; and
//! [`drop_interest`] calls [`Supervisor::stop_watch`] on the last removal so the
//! adapter is torn down. In production the `serve` daemon injects the
//! [`crate::resolver::StubResolver`] (card 09): a `stub` watch spawns the real
//! reference adapter, while a `github-pr` watch still sits `Desired` until its
//! poller ships (card 10) — the supervision wiring is real and the pid is
//! populated as soon as an adapter resolves.
//!
//! Layering stays one-way: `watch` → `supervisor` → {`host`, `bus`, `storage`},
//! plus `watch` → `bus`/`storage` directly for the watch/interest tables. It
//! speaks in domain types ([`WatchEntry`], [`UnwatchOutcome`], …); the wire
//! mapping lives in the binary.

use std::time::Duration;

use mailbox_protocol::{
    GithubLogin, GithubPr, ReviewRequestFilters, SlackFilters, SlackWatch, Topic, TopicError,
    slack_bot_topic, stub_topic,
};
use tracing::{debug, info, warn};

use crate::bus::{Bus, BusError};
use crate::clock::now_millis;
use crate::storage::{
    FilterChange, RecordInterestOutcome, ResumeOutcome, SLACK_BOT_KEY, SessionId, Storage,
    StorageError, SubjectBudget, SubscribeOutcome, WatchFilters, WatchKind, WatchSpec, WatchState,
    WatchTarget, slack_kind,
};
use crate::supervisor::{Supervisor, SupervisorError};

/// A failure recording or dropping a watch. A dedicated sum type so the CLI edge
/// sees one error surface and the causes — a durable storage step, a bus step,
/// driving the supervisor, or an invalid stub label — stay distinguishable.
#[derive(Debug, thiserror::Error)]
pub enum WatchError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Bus(#[from] BusError),
    #[error(transparent)]
    Supervisor(#[from] SupervisorError),
    /// The stub label did not form a valid `stub.<label>` topic.
    #[error("invalid stub label: {0}")]
    Topic(#[from] TopicError),
    /// The watch already exists with other filters, and other sessions are
    /// interested in it (ADR-0029). Nothing was recorded.
    #[error(
        "{topic} is already watched by {other_sessions} other session(s) with {}; one adapter \
         serves every session on a watch, so its filters are shared. Watch it with the same \
         filters to share it, or ask the other session(s) to change them",
        describe_filters(current)
    )]
    FiltersInUse {
        topic: Topic,
        current: WatchFilters,
        other_sessions: u64,
    },
}

/// How a refusal names a watch's filters: their CLI form, or that there are none.
fn describe_filters(filters: &WatchFilters) -> String {
    match filters {
        WatchFilters::Slack(_) if filters.is_empty() => "no --skip filters".to_string(),
        WatchFilters::ReviewRequests(_) if filters.is_empty() => {
            "no --repo or --direct-only filters".to_string()
        }
        WatchFilters::Slack(_) | WatchFilters::ReviewRequests(_) => filters.to_string(),
    }
}

/// Whether a session watching a PR is woken when its head moves (ADR-0036).
///
/// A choice each session makes for itself, not a property of the watch: the
/// adapter always publishes head moves on the PR's push topic, and this decides
/// whether the session is subscribed to it. So two sessions on one PR can choose
/// differently, and neither choice is refused.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PushWakes {
    /// Not woken by pushes. The default: a session that pushed to the PR it
    /// watches learns nothing from its own push, and 16 of 27 watched PRs were
    /// the `gh` user's own on 2026-12-03 (measured; who held each was not).
    #[default]
    Ignore,
    /// Woken by every push, force-pushes included.
    Wake,
}

/// The outcome of recording a watch: the PR topic, this session's interest
/// refcount after attaching, and how the (aligned) subscription resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchRecorded {
    pub topic: Topic,
    pub interest: u64,
    pub subscribe: SubscribeOutcome,
    /// The filters stored on the watch after this call (ADR-0029, ADR-0037);
    /// `None` for a kind that has none.
    pub filters: Option<WatchFilters>,
    /// The PR push topic this session is now subscribed to (ADR-0036); `None`
    /// when it asked not to be woken by pushes, or for a kind with no pushes.
    pub push_topic: Option<Topic>,
}

/// The outcome of dropping a watch: always unsubscribes the session from the PR
/// topic; the interest side depends on whether a watch actually existed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchDropped {
    pub topic: Topic,
    pub outcome: UnwatchOutcome,
}

/// What happened to the watch's interest on `unwatch`. A sum type so the
/// "there was no such watch" case cannot be confused with "dropped, zero left":
/// only the `Dropped` arm carries a remaining count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnwatchOutcome {
    /// This session's interest was removed; `remaining_interest` sessions still
    /// care (0 authorizes card-08 teardown).
    Dropped { remaining_interest: u64 },
    /// No watch existed for this entity; nothing to drop (the session was still
    /// unsubscribed from the topic, idempotently).
    NoSuchWatch,
}

/// A status snapshot: every known watch, plus the calling session's own half when
/// a session ran the command.
#[derive(Debug, Clone, PartialEq)]
pub struct StatusView {
    /// Every watch the bridge knows about. Bridge-global — the same table for every
    /// caller — which is why `status` still has an answer with no session at all.
    pub watches: Vec<WatchEntry>,
    /// The caller's own half, absent when no session ran the command. Nested rather
    /// than a pair of empty vecs so "nobody asked" cannot be read as "you are
    /// subscribed to nothing and have no mail".
    pub session: Option<SessionStatusView>,
}

/// The session-scoped half of a [`StatusView`]: what is true of *this* caller.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionStatusView {
    pub session: SessionId,
    /// The topics this session is subscribed to (card 11): the read behind
    /// "arm-iff-subscribed", surfaced in `status` so it is observable by hand too.
    pub subscriptions: Vec<Topic>,
    pub unread: Vec<(Topic, u64)>,
}

/// The outcome of ending a session (card 11): what was torn down. Counts only —
/// never a body — so it is safe to log verbatim.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SessionEnded {
    pub subscriptions_dropped: u64,
    pub interests_dropped: u64,
    /// Adapters stopped because this session's departure took their last interest.
    pub adapters_stopped: u64,
}

/// The outcome of resuming a session (ADR-0026). Counts only, like
/// [`SessionEnded`], so it is safe to log verbatim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionResumed {
    Resumed {
        subscriptions_restored: u64,
        interests_restored: u64,
        /// Watches asked to run and accepted. `ensure_running` is idempotent, so
        /// this counts watches asked to run, not adapters started.
        watches_ensured: u64,
        /// Watches the supervisor could not be asked to run. The rows are restored
        /// regardless, so this is a partial resume, not a failed one — which is why
        /// it is a count here rather than an `Err` that would discard the rest.
        watches_failed: u64,
    },
    /// The session ended moments ago (ADR-0007's tombstone guard); nothing was
    /// restored and the suspended state waits for the next `SessionStart`.
    RefusedSessionRecentlyEnded,
}

/// One watch as `status` sees it, including its interest refcount and lifecycle
/// state (the `child_pid`, when card 08 sets one, lives inside
/// [`WatchState::Running`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchEntry {
    /// The entity this watch is for (kind + its per-kind fields).
    pub target: WatchTarget,
    pub interval: Duration,
    pub state: WatchState,
    pub interest: u64,
}

/// Record (or reuse) the watch for `pr`, attach `session`'s interest, and
/// subscribe it to the PR topic. Idempotent by `(kind, repo, pr)`: a second
/// session watching the same PR reuses the row and bumps the refcount.
///
/// `pushes` states this session's whole choice about the push topic, the way
/// `--interval` states the interval: [`PushWakes::Wake`] subscribes it, and
/// [`PushWakes::Ignore`] unsubscribes it, so a re-watch without `--push` stops
/// push wakes for this session and no other.
///
/// Interest and subscription are recorded together because they are one user
/// intent ("wake me about this PR"): design/01 notes the subscription "may align
/// with watch_interest", and without the subscription a watch would (in card 08)
/// start a poller yet deliver nothing to the session.
pub async fn record(
    bus: &Bus,
    storage: &Storage,
    supervisor: &Supervisor,
    pr: &GithubPr,
    interval: Duration,
    pushes: PushWakes,
    session: SessionId,
) -> Result<WatchRecorded, WatchError> {
    let spec = WatchSpec {
        target: WatchTarget::GithubPr {
            repo: repo_of(pr),
            pr: pr.number(),
        },
        interval,
    };
    let recorded =
        record_watch(bus, storage, supervisor, spec, pr.topic(), session.clone()).await?;
    let push_topic = pr.push_topic();
    let session_id = session.as_str().to_owned();
    let push_topic = match pushes {
        PushWakes::Wake => {
            subscribe_one(bus, session, &push_topic).await?;
            Some(push_topic)
        }
        PushWakes::Ignore => {
            bus.unsubscribe(session, std::slice::from_ref(&push_topic))
                .await?;
            None
        }
    };
    info!(
        session = session_id.as_str(),
        topic = recorded.topic.as_str(),
        pushes = ?pushes,
        "set the session's push wakes"
    );
    Ok(WatchRecorded {
        push_topic,
        ..recorded
    })
}

/// Record (or reuse) the `stub` watch labelled `label`, attach `session`'s
/// interest, and subscribe it to the `stub.<label>` topic. The stub analogue of
/// [`record`], keyed by `(kind=stub, label, pr=0)` so the same interest /
/// supervision machinery runs the reference adapter. Fails with
/// [`WatchError::Topic`] if `label` does not form a valid topic.
pub async fn record_stub(
    bus: &Bus,
    storage: &Storage,
    supervisor: &Supervisor,
    label: &str,
    interval: Duration,
    count: u64,
    session: SessionId,
) -> Result<WatchRecorded, WatchError> {
    // Validate the label into its topic up front (parse, don't validate), so a
    // bad label is rejected before any row is written.
    let topic = stub_topic(label)?;
    let spec = WatchSpec {
        target: WatchTarget::Stub {
            label: label.to_string(),
            count,
        },
        interval,
    };
    record_watch(bus, storage, supervisor, spec, topic, session).await
}

/// Record (or reuse) the Slack channel or thread watch for `slack`, attach
/// `session`'s interest, and subscribe it to the watch's topic. The Slack analogue
/// of [`record`], keyed by `(kind, key, pr=0)`.
///
/// `skip` is the whole filter set the caller wants, not an addition: a re-watch
/// with none clears them. That matches how every other watch parameter behaves,
/// and the refusal in [`record_watch`] is what stops it clearing another
/// session's filters (ADR-0029).
pub async fn record_slack(
    bus: &Bus,
    storage: &Storage,
    supervisor: &Supervisor,
    slack: &SlackWatch,
    skip: SlackFilters,
    interval: Duration,
    session: SessionId,
) -> Result<WatchRecorded, WatchError> {
    let spec = WatchSpec {
        target: WatchTarget::Slack {
            watch: slack.clone(),
            skip,
        },
        interval,
    };
    record_watch(bus, storage, supervisor, spec, slack.topic(), session).await
}

/// Record (or reuse) the bridge's one bot watch, attach `session`'s
/// interest, and subscribe it to `slack.bot` (design/04). Its filters
/// behave as a channel watch's do (ADR-0029): `skip` is the whole set, and a
/// change is refused while another session shares the watch.
pub async fn record_slack_bot(
    bus: &Bus,
    storage: &Storage,
    supervisor: &Supervisor,
    skip: SlackFilters,
    session: SessionId,
) -> Result<WatchRecorded, WatchError> {
    let spec = WatchSpec {
        target: WatchTarget::SlackBot { skip },
        // The adapter holds a connection and polls nothing.
        interval: Duration::ZERO,
    };
    record_watch(bus, storage, supervisor, spec, slack_bot_topic(), session).await
}

/// Record (or reuse) the review-request watch for `login`, attach `session`'s
/// interest, and subscribe it to `github.review-requests.<login>` (design/03).
/// The analogue of [`record`] for a person rather than a PR, keyed by
/// `(kind, login, pr=0)`.
///
/// `filters` is the whole set, as `skip` is for [`record_slack`]: a re-watch
/// with none clears them, and a change is refused while another session shares
/// the watch (ADR-0037, carrying over ADR-0029).
pub async fn record_review_requests(
    bus: &Bus,
    storage: &Storage,
    supervisor: &Supervisor,
    login: &GithubLogin,
    filters: ReviewRequestFilters,
    interval: Duration,
    session: SessionId,
) -> Result<WatchRecorded, WatchError> {
    let spec = WatchSpec {
        target: WatchTarget::GithubReviewRequests {
            login: login.clone(),
            filters,
        },
        interval,
    };
    record_watch(
        bus,
        storage,
        supervisor,
        spec,
        login.review_requests_topic(),
        session,
    )
    .await
}

/// Shared body of [`record`]/[`record_stub`]: upsert the watch, attach interest,
/// align the subscription, and ask the supervisor to run the adapter. Kind-
/// agnostic — it speaks only in the already-built [`WatchSpec`] and topic — so
/// both watch kinds reuse one interest/subscription/supervision path.
async fn record_watch(
    bus: &Bus,
    storage: &Storage,
    supervisor: &Supervisor,
    spec: WatchSpec,
    topic: Topic,
    session: SessionId,
) -> Result<WatchRecorded, WatchError> {
    // Stamp the interest's last-seen now so the TTL sweeper (card 08) has a fresh
    // liveness baseline; a re-watch refreshes it.
    let (watch_id, interest, filter_change, filters) = match storage
        .record_interest(spec, session.clone(), now_millis())
        .await?
    {
        RecordInterestOutcome::Recorded {
            watch,
            interest,
            filter_change,
            filters,
        } => (watch, interest, filter_change, filters),
        RecordInterestOutcome::FiltersInUse {
            current,
            other_sessions,
        } => {
            return Err(WatchError::FiltersInUse {
                topic,
                current,
                other_sessions,
            });
        }
    };
    info!(
        topic = topic.as_str(),
        interest,
        filter_change = ?filter_change,
        filters = %filters.as_ref().map(ToString::to_string).unwrap_or_default(),
        "attached session interest to watch"
    );
    let subscribe = subscribe_one(bus, session, &topic).await?;

    // Now that interest is attached, ask the supervisor to run the adapter. It is
    // idempotent (one adapter per entity), so a second session watching the same
    // entity reuses the running adapter rather than spawning another. A running
    // adapter read its filters at spawn, so a filter change restarts it.
    match filter_change {
        FilterChange::Unchanged => supervisor.ensure_running(watch_id).await?,
        FilterChange::Replaced => supervisor.respawn(watch_id).await?,
    }

    Ok(WatchRecorded {
        topic,
        interest,
        subscribe,
        filters,
        push_topic: None,
    })
}

/// Drop `session`'s interest in the watch for `pr` and unsubscribe it from the
/// PR topic.
///
/// The watch id is resolved by scanning [`Storage::list_watches`] rather than
/// via `upsert_watch`, precisely so unwatching a PR nobody watches does not
/// *create* a phantom `Desired` row. The unsubscribe happens regardless (the
/// user asked to stop hearing about this PR); interest is only touched when a
/// watch exists.
pub async fn drop_interest(
    bus: &Bus,
    storage: &Storage,
    supervisor: &Supervisor,
    pr: &GithubPr,
    session: SessionId,
) -> Result<WatchDropped, WatchError> {
    let dropped = drop_interest_for(
        bus,
        storage,
        supervisor,
        WatchKind::GithubPr,
        &repo_of(pr),
        pr.number(),
        pr.topic(),
        session.clone(),
    )
    .await?;
    // Whatever the session chose about pushes, it has stopped watching the PR.
    bus.unsubscribe(session, std::slice::from_ref(&pr.push_topic()))
        .await?;
    Ok(dropped)
}

/// Drop `session`'s interest in the `stub` watch labelled `label` and unsubscribe
/// it from `stub.<label>`. The stub analogue of [`drop_interest`].
pub async fn drop_interest_stub(
    bus: &Bus,
    storage: &Storage,
    supervisor: &Supervisor,
    label: &str,
    session: SessionId,
) -> Result<WatchDropped, WatchError> {
    let topic = stub_topic(label)?;
    drop_interest_for(
        bus,
        storage,
        supervisor,
        WatchKind::Stub,
        label,
        0,
        topic,
        session,
    )
    .await
}

/// Drop `session`'s interest in the Slack watch for `slack` and unsubscribe it
/// from the watch's topic. The Slack analogue of [`drop_interest`].
pub async fn drop_interest_slack(
    bus: &Bus,
    storage: &Storage,
    supervisor: &Supervisor,
    slack: &SlackWatch,
    session: SessionId,
) -> Result<WatchDropped, WatchError> {
    drop_interest_for(
        bus,
        storage,
        supervisor,
        slack_kind(slack),
        &slack.key(),
        0,
        slack.topic(),
        session,
    )
    .await
}

/// Drop `session`'s interest in the bot watch and unsubscribe it from
/// `slack.bot`.
pub async fn drop_interest_slack_bot(
    bus: &Bus,
    storage: &Storage,
    supervisor: &Supervisor,
    session: SessionId,
) -> Result<WatchDropped, WatchError> {
    drop_interest_for(
        bus,
        storage,
        supervisor,
        WatchKind::SlackBot,
        SLACK_BOT_KEY,
        0,
        slack_bot_topic(),
        session,
    )
    .await
}

/// Drop `session`'s interest in the review-request watch for `login` and
/// unsubscribe it. The analogue of [`drop_interest`].
pub async fn drop_interest_review_requests(
    bus: &Bus,
    storage: &Storage,
    supervisor: &Supervisor,
    login: &GithubLogin,
    session: SessionId,
) -> Result<WatchDropped, WatchError> {
    drop_interest_for(
        bus,
        storage,
        supervisor,
        WatchKind::GithubReviewRequests,
        login.as_str(),
        0,
        login.review_requests_topic(),
        session,
    )
    .await
}

/// Shared body of [`drop_interest`]/[`drop_interest_stub`]: find the watch by its
/// `(kind, repo, pr)` identity, remove interest (stopping the adapter on the last
/// leaver), and unsubscribe the session regardless. Kind-agnostic so both watch
/// kinds reuse one teardown path.
#[allow(clippy::too_many_arguments)]
async fn drop_interest_for(
    bus: &Bus,
    storage: &Storage,
    supervisor: &Supervisor,
    kind: WatchKind,
    repo: &str,
    pr: u64,
    topic: Topic,
    session: SessionId,
) -> Result<WatchDropped, WatchError> {
    let existing = storage.list_watches().await?.into_iter().find(|w| {
        w.target.kind() == kind && w.target.repo_column() == repo && w.target.pr_column() == pr
    });

    let outcome = match existing {
        Some(watch) => {
            let remaining_interest = storage.remove_interest(watch.id, session.clone()).await?;
            info!(
                repo = %repo,
                pr,
                interest = remaining_interest,
                "dropped session interest from watch"
            );
            // The last interested session leaving is what authorizes teardown
            // (design/01 rule 5): stop the adapter and mark the watch stopped.
            if remaining_interest == 0 {
                supervisor.stop_watch(watch.id).await?;
            }
            UnwatchOutcome::Dropped { remaining_interest }
        }
        None => UnwatchOutcome::NoSuchWatch,
    };

    bus.unsubscribe(session, std::slice::from_ref(&topic))
        .await?;

    Ok(WatchDropped { topic, outcome })
}

/// Snapshot every watch (with interest counts + lifecycle state), and — when the
/// caller is a session — that session's subscriptions and per-topic unread counts.
/// A pure read: it advances no cursor.
///
/// `session` is optional because only the second half needs one. The watch table is
/// bridge-global, so a caller with no session (a human at a terminal) still gets the
/// answer to "what is the bridge doing?" rather than a refusal.
pub async fn status(storage: &Storage, session: Option<SessionId>) -> Result<StatusView, BusError> {
    let mut watches = Vec::new();
    for watch in storage.list_watches().await? {
        let interest = storage.interest_count(watch.id).await?;
        watches.push(WatchEntry {
            target: watch.target,
            interval: watch.interval,
            state: watch.state,
            interest,
        });
    }
    let session = match session {
        Some(session) => Some(session_status(storage, session).await?),
        None => None,
    };
    Ok(StatusView { watches, session })
}

/// The session-scoped half of [`status`]: what one session is on, and what is waiting
/// for it.
async fn session_status(
    storage: &Storage,
    session: SessionId,
) -> Result<SessionStatusView, BusError> {
    let subscriptions = storage.session_subscriptions(session.clone()).await?;
    // Counts, not subjects: `status` answers "is there anything waiting?", and what
    // that mail is about is what `read` is for. It is the same query the wake uses,
    // so the two can never disagree about what "unread" means.
    let unread = storage
        .unread_digest(session.clone(), SubjectBudget::CountsOnly)
        .await?
        .into_topics()
        .into_iter()
        .map(|digest| (digest.topic, digest.unread.get()))
        .collect();
    Ok(SessionStatusView {
        session,
        subscriptions,
        unread,
    })
}

/// End `session`: suspend all its subscriptions and interests (kept aside for a
/// resume, ADR-0026), and stop the adapter
/// for every watch whose interest thereby reached zero (design/01 rule 5, feeding
/// the card-08 supervisor). The durable teardown is one atomic storage step; the
/// adapter stops are driven from its result. This is the bridge half of the
/// harness `SessionEnd` hook (card 11): no zombie poller outlives the session.
pub async fn end_session(
    storage: &Storage,
    supervisor: &Supervisor,
    session: SessionId,
) -> Result<SessionEnded, WatchError> {
    let outcome = storage.end_session(session.clone(), now_millis()).await?;

    // The durable rows are already committed, so one adapter's stop failing must
    // NOT abort the others — an early return here would leak the later emptied
    // watches' pollers (a zombie). Try to stop EVERY emptied watch, collect any
    // errors, and only then decide what to surface.
    let mut stopped = 0u64;
    let mut first_err: Option<SupervisorError> = None;
    for watch_id in &outcome.emptied_watches {
        // The last interested session leaving authorizes teardown; stop the adapter
        // and mark the watch stopped (idempotent — a no-op if nothing is running).
        match supervisor.stop_watch(*watch_id).await {
            Ok(()) => stopped += 1,
            Err(err) => {
                warn!(
                    session = session.as_str(),
                    watch = watch_id.get(),
                    error = %err,
                    "could not stop an orphaned adapter during session end; continuing with the rest"
                );
                first_err.get_or_insert(err);
            }
        }
    }

    info!(
        session = session.as_str(),
        subscriptions_dropped = outcome.subscriptions_removed,
        interests_dropped = outcome.interests_removed,
        adapters_stopped = stopped,
        adapters_failed = outcome.emptied_watches.len() as u64 - stopped,
        "ended session and stopped its now-orphaned adapters"
    );

    // The session's live rows are suspended regardless; only surface an error once every
    // watch has been attempted, so no orphan is skipped by a fail-fast.
    if let Some(err) = first_err {
        return Err(WatchError::Supervisor(err));
    }
    Ok(SessionEnded {
        subscriptions_dropped: outcome.subscriptions_removed,
        interests_dropped: outcome.interests_removed,
        adapters_stopped: stopped,
    })
}

/// Resume `session` (ADR-0026): restore the subscriptions and interests it had when
/// it ended, then make sure every watch it is interested in has a running adapter.
///
/// The `SessionStart` hook's second half, after the inbox registration. It is the
/// inverse of [`end_session`]: that suspended the rows and stopped the adapters
/// nobody else wanted; this restores the rows and starts them again. A `github-pr`
/// adapter restarts from its persisted baseline (design/01), so a PR that merged or
/// failed CI while the session was away is reported as a transition, not missed.
///
/// Ensures EVERY interested watch, not just the restored ones, because an interest
/// can outlive the session's process without being suspended: a daemon restart
/// while the app was closed leaves the interest in place and the watch `Stopped`
/// (the startup reconcile found no live session), and nothing else would start it.
///
/// Like [`end_session`], one watch failing to start must not stop the rest from
/// being tried. Unlike it, the failures are reported as a count in the success value:
/// the restore has already committed, and an `Err` would tell the hook nothing was
/// resumed when almost everything was.
pub async fn resume_session(
    storage: &Storage,
    supervisor: &Supervisor,
    session: SessionId,
) -> Result<SessionResumed, WatchError> {
    let (subscriptions_restored, interests_restored, watches) = match storage
        .resume_session(session.clone(), now_millis())
        .await?
    {
        ResumeOutcome::Resumed {
            subscriptions_restored,
            interests_restored,
            watches,
        } => (subscriptions_restored, interests_restored, watches),
        ResumeOutcome::RefusedSessionRecentlyEnded => {
            warn!(
                session = session.as_str(),
                "did not resume the session's watches: it ended moments ago (tombstone guard)"
            );
            return Ok(SessionResumed::RefusedSessionRecentlyEnded);
        }
    };

    let mut ensured = 0u64;
    let mut failed = 0u64;
    for watch_id in &watches {
        match supervisor.ensure_running(*watch_id).await {
            Ok(()) => ensured += 1,
            Err(err) => {
                failed += 1;
                warn!(
                    session = session.as_str(),
                    watch = watch_id.get(),
                    error = %err,
                    "could not start a resumed session's watch; continuing with the rest"
                );
            }
        }
    }

    if failed > 0 {
        warn!(
            session = session.as_str(),
            subscriptions_restored,
            interests_restored,
            watches_ensured = ensured,
            watches_failed = failed,
            "resumed session but some of its watches could not be started"
        );
    } else if subscriptions_restored == 0 && interests_restored == 0 && watches.is_empty() {
        // The common case: `SessionStart` also fires on startup and compact, where
        // there is nothing to resume.
        debug!(
            session = session.as_str(),
            "resumed session had nothing suspended and no watches"
        );
    } else {
        info!(
            session = session.as_str(),
            subscriptions_restored,
            interests_restored,
            watches_ensured = ensured,
            "resumed session and ensured its watches are running"
        );
    }
    Ok(SessionResumed::Resumed {
        subscriptions_restored,
        interests_restored,
        watches_ensured: ensured,
        watches_failed: failed,
    })
}

/// `owner/repo`, the watch identity's repo segment.
fn repo_of(pr: &GithubPr) -> String {
    format!("{}/{}", pr.owner(), pr.repo())
}

/// Subscribe `session` to exactly one `topic` and pull out its single per-topic
/// outcome. `Bus::subscribe` returns one outcome per requested topic, so for a
/// single topic there is always exactly one.
async fn subscribe_one(
    bus: &Bus,
    session: SessionId,
    topic: &Topic,
) -> Result<SubscribeOutcome, BusError> {
    let mut summary = bus.subscribe(session, std::slice::from_ref(topic)).await?;
    // Exactly one topic requested ⇒ exactly one outcome; `expect` documents that
    // invariant rather than inventing a fallback for an impossible empty vec.
    let (_, outcome) = summary
        .pop()
        .expect("subscribe to one topic returns one outcome");
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::StorageConfig;
    use crate::supervisor::{RestartPolicy, UnavailableResolver};
    use mailbox_protocol::{AdapterId, Timestamp};
    use std::sync::Arc;

    #[test]
    fn a_refusal_names_the_filters_in_force_as_flags() {
        let filter = |raw: &str| mailbox_protocol::SlackFilter::parse(raw).unwrap();
        assert_eq!(
            describe_filters(&WatchFilters::Slack(SlackFilters::default())),
            "no --skip filters"
        );
        assert_eq!(
            describe_filters(&WatchFilters::Slack(SlackFilters::new(vec![
                filter("app=A1"),
                filter("user=U1")
            ]))),
            "--skip app=A1 --skip user=U1",
            "one flag per filter, in the canonical order, so it can be pasted back"
        );
        assert_eq!(
            describe_filters(&WatchFilters::ReviewRequests(
                ReviewRequestFilters::default()
            )),
            "no --repo or --direct-only filters"
        );
        assert_eq!(
            describe_filters(&WatchFilters::ReviewRequests(ReviewRequestFilters::new(
                [
                    mailbox_protocol::GithubRepo::parse("o/b").unwrap(),
                    mailbox_protocol::GithubRepo::parse("o/a").unwrap(),
                ],
                mailbox_protocol::RequestRoute::Direct,
            ))),
            "--repo o/a --repo o/b --direct-only"
        );
    }

    /// The refusal reaches the caller as `FiltersInUse` and records nothing; the
    /// sole session's change is recorded and echoed. No adapter resolves here, so
    /// the respawn itself is covered in `tests/supervision.rs`.
    #[tokio::test(flavor = "current_thread")]
    async fn record_slack_refuses_a_shared_change_and_records_a_sole_one() {
        let (bus, storage, supervisor, _dir) = fresh().await;
        let channel = SlackWatch::parse_channel_key("C0C83CXLUL8").unwrap();
        let skip = SlackFilters::new(vec![
            mailbox_protocol::SlackFilter::parse("user=U0AB7RJSQBE,app=A08SF47R6P4").unwrap(),
        ]);
        let a = SessionId::new("s-a");
        let b = SessionId::new("s-b");
        let interval = Duration::from_secs(60);

        let recorded = record_slack(
            &bus,
            &storage,
            &supervisor,
            &channel,
            skip.clone(),
            interval,
            a.clone(),
        )
        .await
        .unwrap();
        assert_eq!(recorded.filters, Some(WatchFilters::Slack(skip.clone())));

        let refused = record_slack(
            &bus,
            &storage,
            &supervisor,
            &channel,
            SlackFilters::default(),
            interval,
            b.clone(),
        )
        .await
        .unwrap_err();
        match refused {
            WatchError::FiltersInUse {
                current,
                other_sessions,
                ..
            } => {
                assert_eq!(
                    (current, other_sessions),
                    (WatchFilters::Slack(skip.clone()), 1)
                );
            }
            other => panic!("expected FiltersInUse, got {other:?}"),
        }
        assert!(
            storage.session_subscriptions(b).await.unwrap().is_empty(),
            "the refused session was not subscribed either"
        );

        let cleared = record_slack(
            &bus,
            &storage,
            &supervisor,
            &channel,
            SlackFilters::default(),
            interval,
            a,
        )
        .await
        .unwrap();
        assert_eq!(
            cleared.filters,
            Some(WatchFilters::Slack(SlackFilters::default()))
        );
        supervisor.shutdown().await.unwrap();
    }

    // These unit tests use the `UnavailableResolver`, so `record` records intent
    // and drives the supervisor but no adapter is spawned (the watch stays
    // `Desired`). The full spawn/stop lifecycle with a real fixture adapter is
    // exercised in `tests/supervision.rs`.
    async fn fresh() -> (Bus, Storage, Supervisor, tempfile::TempDir) {
        let dir = tempfile::TempDir::new().unwrap();
        let storage = Storage::open(StorageConfig::at(dir.path().join("mailbox.db")))
            .await
            .unwrap();
        let bus = Bus::new(storage.clone());
        let supervisor = Supervisor::spawn(
            storage.clone(),
            bus.clone(),
            Arc::new(UnavailableResolver),
            RestartPolicy::default(),
        );
        (bus, storage, supervisor, dir)
    }

    fn pr(n: u64) -> GithubPr {
        GithubPr::new("octocat", "hello-world", n).unwrap()
    }

    #[tokio::test]
    async fn record_is_idempotent_and_refcounts_interest() {
        let (bus, storage, supervisor, _dir) = fresh().await;
        let pr = pr(1);

        let first = record(
            &bus,
            &storage,
            &supervisor,
            &pr,
            Duration::from_secs(30),
            PushWakes::Ignore,
            SessionId::new("s1"),
        )
        .await
        .unwrap();
        assert_eq!(first.interest, 1);

        // A second session shares the one watch and bumps interest to 2.
        let second = record(
            &bus,
            &storage,
            &supervisor,
            &pr,
            Duration::from_secs(30),
            PushWakes::Ignore,
            SessionId::new("s2"),
        )
        .await
        .unwrap();
        assert_eq!(second.interest, 2);
        assert_eq!(
            storage.list_watches().await.unwrap().len(),
            1,
            "one shared watch"
        );
    }

    /// Push wakes are each session's own choice (ADR-0036): one session opting
    /// in neither refuses nor changes another on the same watch, a re-watch
    /// without it opts that session back out, and unwatch drops both topics.
    #[tokio::test]
    async fn push_wakes_are_chosen_per_session_and_restated_by_each_watch() {
        let (bus, storage, supervisor, _dir) = fresh().await;
        let pr = pr(1);
        let watch = |pushes, session: &'static str| {
            record(
                &bus,
                &storage,
                &supervisor,
                &pr,
                Duration::from_secs(30),
                pushes,
                SessionId::new(session),
            )
        };
        let subs = |session: &'static str| storage.session_subscriptions(SessionId::new(session));

        let author = watch(PushWakes::Ignore, "author").await.unwrap();
        assert_eq!(author.push_topic, None);
        let reviewer = watch(PushWakes::Wake, "reviewer").await.unwrap();
        assert_eq!(reviewer.push_topic, Some(pr.push_topic()));
        assert_eq!(reviewer.interest, 2, "one shared watch, nothing refused");

        assert!(subs("reviewer").await.unwrap().contains(&pr.push_topic()));
        assert!(
            !subs("author").await.unwrap().contains(&pr.push_topic()),
            "the author's choice is untouched by the reviewer's"
        );

        watch(PushWakes::Ignore, "reviewer").await.unwrap();
        assert!(
            !subs("reviewer").await.unwrap().contains(&pr.push_topic()),
            "a re-watch without --push states the session's whole choice"
        );

        watch(PushWakes::Wake, "reviewer").await.unwrap();
        drop_interest(&bus, &storage, &supervisor, &pr, SessionId::new("reviewer"))
            .await
            .unwrap();
        let left = subs("reviewer").await.unwrap();
        assert!(
            !left.contains(&pr.topic()) && !left.contains(&pr.push_topic()),
            "{left:?}"
        );
    }

    /// GitHub logins are case-insensitive, so two spellings are one watch, one
    /// refcount and one poller; and the drop finds the row the record wrote.
    #[tokio::test]
    async fn review_request_watches_share_one_row_whatever_the_login_case() {
        let (bus, storage, supervisor, _dir) = fresh().await;
        let upper = GithubLogin::parse("Octocat").unwrap();
        let lower = GithubLogin::parse("octocat").unwrap();
        let other = GithubLogin::parse("hubot").unwrap();
        let interval = Duration::from_secs(60);
        for (login, session) in [(&upper, "s1"), (&lower, "s2"), (&other, "s1")] {
            record_review_requests(
                &bus,
                &storage,
                &supervisor,
                login,
                ReviewRequestFilters::default(),
                interval,
                SessionId::new(session),
            )
            .await
            .unwrap();
        }
        let watches = storage.list_watches().await.unwrap();
        assert_eq!(watches.len(), 2, "one row per person: {watches:?}");

        for (login, session, remaining_interest) in
            [(&lower, "s1", 1), (&upper, "s2", 0), (&other, "s1", 0)]
        {
            let dropped = drop_interest_review_requests(
                &bus,
                &storage,
                &supervisor,
                login,
                SessionId::new(session),
            )
            .await
            .unwrap();
            assert_eq!(
                dropped.outcome,
                UnwatchOutcome::Dropped { remaining_interest },
                "{login} by {session}"
            );
        }
    }

    #[tokio::test]
    async fn watch_by_a_resumed_session_within_guard_takes_the_explicit_path() {
        // A watch is an EXPLICIT, live-turn action, so `record` → `bus.subscribe`
        // must take the unguarded Explicit path: even when the same id's session
        // ended a beat ago (a tombstone within the guard window), the subscribe
        // PROCEEDS rather than being refused like the auto-inbox re-registration.
        // This is the watch-driven half of the fix (the plain-subscribe half is
        // covered by the storage + CLI e2e tests).
        let (bus, storage, supervisor, _dir) = fresh().await;
        let pr = pr(1);
        let session = SessionId::new("s-resumed");

        // The session ended just now: tombstone within SUBSCRIBE_TOMBSTONE_GUARD_MS.
        storage
            .end_session(session.clone(), now_millis())
            .await
            .unwrap();

        let recorded = record(
            &bus,
            &storage,
            &supervisor,
            &pr,
            Duration::from_secs(30),
            PushWakes::Ignore,
            session.clone(),
        )
        .await
        .unwrap();
        assert!(
            matches!(recorded.subscribe, SubscribeOutcome::Subscribed { .. }),
            "an explicit watch by a resumed session proceeds, not refused: {:?}",
            recorded.subscribe
        );
        // The subscription is real (delivery can flow), and the tombstone was cleared.
        let subs = storage.session_subscriptions(session).await.unwrap();
        assert!(
            subs.contains(&pr.topic()),
            "the resumed session is subscribed to the PR topic: {subs:?}"
        );
    }

    #[tokio::test]
    async fn drop_interest_reports_remaining_and_no_such_watch() {
        let (bus, storage, supervisor, _dir) = fresh().await;
        let watched = pr(1);
        record(
            &bus,
            &storage,
            &supervisor,
            &watched,
            Duration::from_secs(30),
            PushWakes::Ignore,
            SessionId::new("s1"),
        )
        .await
        .unwrap();

        let dropped = drop_interest(&bus, &storage, &supervisor, &watched, SessionId::new("s1"))
            .await
            .unwrap();
        assert_eq!(
            dropped.outcome,
            UnwatchOutcome::Dropped {
                remaining_interest: 0
            }
        );

        // Unwatching a PR nobody watches is NoSuchWatch — and creates no row.
        let none = drop_interest(&bus, &storage, &supervisor, &pr(2), SessionId::new("s1"))
            .await
            .unwrap();
        assert_eq!(none.outcome, UnwatchOutcome::NoSuchWatch);
        assert_eq!(
            storage.list_watches().await.unwrap().len(),
            1,
            "unwatch must not create a phantom watch"
        );
    }

    #[tokio::test]
    async fn status_reports_watches_interest_and_unread() {
        let (bus, storage, supervisor, _dir) = fresh().await;
        let pr = pr(1);
        let recorded = record(
            &bus,
            &storage,
            &supervisor,
            &pr,
            Duration::from_secs(45),
            PushWakes::Ignore,
            SessionId::new("s1"),
        )
        .await
        .unwrap();

        // An event after the watch/subscribe is unread for s1.
        bus.publish(
            recorded.topic.clone(),
            AdapterId("a".to_string()),
            Timestamp(0),
            serde_json::json!({"i": 0}),
            None,
        )
        .await
        .unwrap();

        let view = status(&storage, Some(SessionId::new("s1"))).await.unwrap();
        assert_eq!(view.watches.len(), 1);
        let entry = &view.watches[0];
        assert_eq!(
            entry.target,
            WatchTarget::GithubPr {
                repo: "octocat/hello-world".to_string(),
                pr: 1
            }
        );
        assert_eq!(entry.interest, 1);
        assert_eq!(
            entry.state,
            WatchState::Desired,
            "the UnavailableResolver spawns no adapter, so the watch stays desired"
        );
        let session = view.session.expect("a status asked for s1 has s1's half");
        assert_eq!(session.session, SessionId::new("s1"));
        assert_eq!(session.subscriptions, vec![recorded.topic.clone()]);
        assert_eq!(session.unread, vec![(recorded.topic, 1)]);
    }

    /// The watch table is bridge-global, so it is the same table with no session at
    /// all — and the session half is then absent rather than empty. This is what lets
    /// a human at a terminal ask "what is the bridge doing?" without inventing an id.
    #[tokio::test]
    async fn status_with_no_session_reports_the_watches_and_no_session_half() {
        let (bus, storage, supervisor, _dir) = fresh().await;
        let watched = pr(1);
        record(
            &bus,
            &storage,
            &supervisor,
            &watched,
            Duration::from_secs(30),
            PushWakes::Ignore,
            SessionId::new("s1"),
        )
        .await
        .unwrap();

        let view = status(&storage, None).await.unwrap();
        assert_eq!(view.watches.len(), 1, "the global half still answers");
        assert_eq!(
            view.watches[0].interest, 1,
            "interest counts every session, so it does not depend on the caller"
        );
        assert!(
            view.session.is_none(),
            "no caller means no subscriptions to report, not an empty list"
        );
    }

    #[tokio::test]
    async fn end_session_drops_the_departing_session_and_leaves_others() {
        let (bus, storage, supervisor, _dir) = fresh().await;
        let watched = pr(1);
        // Two sessions watch the same PR; only one leaves.
        record(
            &bus,
            &storage,
            &supervisor,
            &watched,
            Duration::from_secs(30),
            PushWakes::Ignore,
            SessionId::new("leaver"),
        )
        .await
        .unwrap();
        record(
            &bus,
            &storage,
            &supervisor,
            &watched,
            Duration::from_secs(30),
            PushWakes::Ignore,
            SessionId::new("stayer"),
        )
        .await
        .unwrap();

        let ended = end_session(&storage, &supervisor, SessionId::new("leaver"))
            .await
            .unwrap();
        assert_eq!(ended.subscriptions_dropped, 1);
        assert_eq!(ended.interests_dropped, 1);
        // The other session still cares, so no adapter was orphaned/stopped.
        assert_eq!(ended.adapters_stopped, 0);

        // The leaver is gone from status; the shared watch's interest is now 1.
        let view = status(&storage, Some(SessionId::new("leaver")))
            .await
            .unwrap();
        let session = view
            .session
            .expect("a status asked for the leaver has its half");
        assert!(session.subscriptions.is_empty());
        assert_eq!(view.watches[0].interest, 1);

        // The last session leaving empties the watch (drives supervisor teardown).
        let ended = end_session(&storage, &supervisor, SessionId::new("stayer"))
            .await
            .unwrap();
        assert_eq!(ended.adapters_stopped, 1);
    }
}

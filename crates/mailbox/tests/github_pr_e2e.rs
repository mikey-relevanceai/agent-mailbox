//! github-pr adapter end-to-end through the REAL supervisor (card 10).
//!
//! Spawns an actual `mailbox serve` daemon whose github-pr resolver points at the
//! freshly built `mailbox-github-pr-adapter`, with the adapter's `gh` overridden
//! (`MAILBOX_GH_BIN`) to a FAKE that emits recorded fixtures. So it exercises the
//! exact production chain: CLI `watch github-pr` → serve → supervisor → github-pr
//! resolver → spawn the adapter (with the persisted baseline injected into its
//! config) → the adapter polls `gh`, publishes edges, and emits `Baseline` lines →
//! the host relays those to storage → `read` surfaces the edges.
//!
//! It proves the load-bearing card-10 property THROUGH THE BRIDGE:
//! - a conflict transition surfaces in `read` (edge-triggered publish), and
//! - the baseline round-trips (the `adapter_baseline` row is populated by the
//!   adapter's `Baseline` line), so a persistent conflict fires EXACTLY ONCE even
//!   though the fake keeps reporting conflicting on every subsequent poll.
//!
//! Flakiness discipline mirrors `stub_e2e.rs`: poll the socket for readiness and
//! poll `read`/the DB with bounded deadlines; the daemon child is reaped on drop,
//! tearing down the adapter it spawned.

use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use tempfile::TempDir;

// ---- locating the binaries under test -----------------------------------------

mod common;

// The ONE session-stripping spawner + bin path (tests/common): a test must never
// inherit the developer's CLAUDE_CODE_SESSION_ID.
use common::{mailbox_bin, mailbox_command};

/// The freshly built github-pr adapter, beside the `mailbox` bin in the shared
/// target dir. A full `cargo test --workspace` builds it in the build phase; the
/// on-demand build is a fallback for `cargo test -p mailbox` alone.
fn github_pr_adapter_bin() -> String {
    let dir = Path::new(mailbox_bin())
        .parent()
        .expect("mailbox bin has a parent dir")
        .to_path_buf();
    let bin = dir.join("mailbox-github-pr-adapter");
    if !bin.exists() {
        let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
        let status = Command::new(cargo)
            .args(["build", "-p", "mailbox-github-pr-adapter"])
            .status()
            .expect("build mailbox-github-pr-adapter");
        assert!(
            status.success(),
            "failed to build mailbox-github-pr-adapter"
        );
    }
    bin.to_str().expect("adapter bin path is utf8").to_string()
}

// ---- the fake gh: the one the adapter tests use, shared so the two cannot drift ---

const FAKE_GH: &str = include_str!("../../../adapters/github-pr-adapter/tests/fake-gh.sh");

/// Write the fake gh + its fixtures into a dir: poll 0 mergeable, poll 1+
/// conflicting (the clamp repeats the tail, so conflicting persists on every later
/// poll). Review/comment/thread lists are all empty (only mergeability changes).
fn write_fake_gh(dir: &Path) -> PathBuf {
    let script = dir.join("fake-gh.sh");
    std::fs::write(&script, FAKE_GH).expect("write fake gh");
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).expect("chmod fake gh");

    for seq in ["reviews", "issue_comments", "thread_comments"] {
        std::fs::write(dir.join(format!("{seq}.0")), "[]").unwrap();
    }
    std::fs::write(
        dir.join("pr.0"),
        r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"OPEN","mergeable":"MERGEABLE","statusCheckRollup":[]}"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("pr.1"),
        r#"{"headRefOid":"c434be7caa0000000000000000000000000000aa","state":"OPEN","mergeable":"CONFLICTING","statusCheckRollup":[]}"#,
    )
    .unwrap();
    // Review requests: acme/web#1 is pending before the watch starts; from the
    // second poll on, acme/api#7 is requested too (the clamp repeats it).
    let item = |repo: &str, number: u64| {
        serde_json::json!({
            "number": number,
            "html_url": format!("https://github.com/{repo}/pull/{number}"),
            "repository_url": format!("https://api.github.com/repos/{repo}"),
            "pull_request": {},
        })
    };
    let page = |items: Vec<serde_json::Value>| {
        serde_json::json!({ "total_count": items.len(), "incomplete_results": false, "items": items })
            .to_string()
    };
    std::fs::write(dir.join("search.0"), page(vec![item("acme/web", 1)])).unwrap();
    std::fs::write(
        dir.join("search.1"),
        page(vec![item("acme/web", 1), item("acme/api", 7)]),
    )
    .unwrap();
    script
}

// ---- daemon helpers (self-contained, like stub_e2e.rs) ------------------------

fn socket_for(db_path: &Path) -> PathBuf {
    db_path.parent().unwrap().join("mailbox.sock")
}

fn wait_for_socket(socket: &Path, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        if StdUnixStream::connect(socket).is_ok() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "daemon socket {} not ready within {timeout:?}",
            socket.display()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

struct Daemon {
    child: Child,
    db_path: PathBuf,
    _dir: TempDir,
    gh_dir: TempDir,
}

impl Daemon {
    fn start() -> Self {
        let dir = TempDir::new().expect("tempdir");
        let gh_dir = TempDir::new().expect("gh tempdir");
        let db_path = dir.path().join("mailbox.db");
        let socket_path = socket_for(&db_path);
        let fake_gh = write_fake_gh(gh_dir.path());

        let child = mailbox_command()
            .arg("serve")
            .env("AGENT_MAILBOX_DB", &db_path)
            // The daemon reads Claude Code's session registry to find each
            // subscriber's inbox socket, so it MUST be pointed at a tempdir —
            // without this a test could deliver its wake onto a REAL session.
            .env(
                "MAILBOX_CLAUDE_SESSIONS_DIR",
                dir.path().join("claude-sessions"),
            )
            // The github-pr resolver runs the freshly built adapter...
            .env("MAILBOX_GH_ADAPTER_BIN", github_pr_adapter_bin())
            // ...and the adapter (inheriting serve's env) reaches the FAKE gh.
            .env("MAILBOX_GH_BIN", &fake_gh)
            .env("MAILBOX_FAKE_GH_DIR", gh_dir.path())
            .env("RUST_LOG", "error")
            .stdin(Stdio::null())
            .spawn()
            .expect("spawn mailbox serve");
        let daemon = Daemon {
            child,
            db_path,
            _dir: dir,
            gh_dir,
        };
        wait_for_socket(&socket_path, Duration::from_secs(10));
        daemon
    }

    /// Run a one-shot `mailbox` client command **as `session`**, via the env var
    /// Claude Code exports into every tool call. That is the only way a command
    /// learns whose session it is — there is no `--session` flag.
    fn run_as(&self, session: &str, args: &[&str]) -> Output {
        mailbox_command()
            .args(args)
            .env("AGENT_MAILBOX_DB", &self.db_path)
            .env("CLAUDE_CODE_SESSION_ID", session)
            .env("RUST_LOG", "error")
            .output()
            .expect("run mailbox client")
    }

    /// The raw `adapter_baseline.baseline` JSON text for the single watch, or
    /// `None` if the row is not yet populated. A direct read proving the adapter's
    /// `Baseline` line reached storage through the host relay.
    fn baseline_row(&self) -> Option<String> {
        let conn = rusqlite::Connection::open(&self.db_path).ok()?;
        conn.query_row("SELECT baseline FROM adapter_baseline", [], |row| {
            row.get::<_, String>(0)
        })
        .ok()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        // Graceful teardown: SIGTERM lets `serve` run its supervisor shutdown,
        // which tears down and reaps the github-pr adapter it spawned, so no
        // poller (nor its `gh` child) is orphaned. Fall back to SIGKILL if it does
        // not exit promptly.
        let pid = nix::unistd::Pid::from_raw(self.child.id() as i32);
        let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGTERM);
        for _ in 0..150 {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) => std::thread::sleep(Duration::from_millis(20)),
                Err(_) => break,
            }
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn assert_ok(output: &Output, what: &str) {
    assert!(
        output.status.success(),
        "{what} should exit 0; got {:?}\nstderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn parse_json(text: &str) -> serde_json::Value {
    serde_json::from_str(text.trim()).unwrap_or_else(|e| panic!("not JSON: {e}\n{text}"))
}

/// Read `session`'s unread events (advancing its cursor) as a JSON array.
fn read_events(daemon: &Daemon, session: &str) -> Vec<serde_json::Value> {
    let out = daemon.run_as(session, &["--json", "read"]);
    assert_ok(&out, "read");
    let value = parse_json(&String::from_utf8_lossy(&out.stdout));
    value["events"].as_array().cloned().unwrap_or_default()
}

fn count_conflicts(events: &[serde_json::Value]) -> usize {
    events
        .iter()
        .filter(|e| e["body"]["edge"] == "mergeable_conflicting")
        .count()
}

/// The single watch's running adapter pid from `status`, or `None` if it is not
/// currently `running` with a pid.
fn adapter_pid(daemon: &Daemon, session: &str) -> Option<u64> {
    let out = daemon.run_as(session, &["--json", "status"]);
    assert_ok(&out, "status");
    let value = parse_json(&String::from_utf8_lossy(&out.stdout));
    value["watches"].as_array()?.first()?["pid"].as_u64()
}

/// Poll `f` until `Some`, or panic after `timeout`.
fn poll_until<T>(what: &str, timeout: Duration, mut f: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = f() {
            return value;
        }
        assert!(Instant::now() < deadline, "condition never held: {what}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

// ==== the round-trip proof =====================================================

/// A github-pr watch spawns the real adapter (fake gh), the conflict edge surfaces
/// in `read`, the baseline round-trips into `adapter_baseline`, and the persistent
/// conflict fires EXACTLY ONCE across many polls (baseline dedup through the bridge).
#[test]
fn github_pr_conflict_surfaces_once_and_baseline_round_trips() {
    let daemon = Daemon::start();
    let session = "s1";

    // Full production path: watch → serve → supervisor → resolver → spawn adapter.
    assert_ok(
        &daemon.run_as(
            session,
            &[
                "watch",
                "github-pr",
                "octocat/hello-world#42",
                "--interval",
                "1",
            ],
        ),
        "watch github-pr",
    );

    // Accumulate reads until the conflict edge surfaces (poll 0 baselines clean,
    // poll ~1 flips to conflicting → one conflict edge).
    let mut conflicts = 0usize;
    let deadline = Instant::now() + Duration::from_secs(15);
    while conflicts == 0 {
        assert!(
            Instant::now() < deadline,
            "the conflict edge never surfaced through the bridge"
        );
        conflicts += count_conflicts(&read_events(&daemon, session));
        if conflicts == 0 {
            std::thread::sleep(Duration::from_millis(200));
        }
    }
    assert_eq!(conflicts, 1, "the conflict transition published once");

    // The baseline round-tripped: the adapter's `Baseline` line reached the
    // `adapter_baseline` row via the host relay, now reflecting conflicting.
    let baseline = {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(row) = daemon.baseline_row() {
                break row;
            }
            assert!(
                Instant::now() < deadline,
                "the adapter baseline never reached storage"
            );
            std::thread::sleep(Duration::from_millis(200));
        }
    };
    assert!(
        baseline.contains("conflicting"),
        "the persisted baseline should reflect the conflicting state: {baseline}"
    );

    // Keep reading across several more polls: the fake keeps reporting conflicting,
    // but the persisted baseline already says conflicting, so NO further conflict
    // edge is published — edge-triggered exactly-once, end to end through the bridge.
    let watch_more = Instant::now() + Duration::from_secs(4);
    while Instant::now() < watch_more {
        conflicts += count_conflicts(&read_events(&daemon, session));
        std::thread::sleep(Duration::from_millis(400));
    }
    assert_eq!(
        conflicts, 1,
        "a persistent conflict must fire exactly once (baseline dedup through the bridge)"
    );
}

// ==== review item E: no re-fire across a REAL adapter restart ===================

/// The whole ac-10-2 composition end to end: a conflict fires and its baseline
/// round-trips to `adapter_baseline`; then the adapter process is SIGKILLed so the
/// supervisor CRASH-RESTARTS it (re-reading the persisted baseline and injecting it
/// into the new child's config); the restarted adapter, seeing the same conflicting
/// state, re-fires NOTHING. Proves `get_baseline`→inject→new process→no re-fire.
#[test]
fn no_refire_across_a_real_adapter_restart() {
    let daemon = Daemon::start();
    let session = "s1";

    assert_ok(
        &daemon.run_as(
            session,
            &[
                "watch",
                "github-pr",
                "octocat/hello-world#42",
                "--interval",
                "1",
            ],
        ),
        "watch github-pr",
    );

    // Wait for the conflict to fire AND its baseline to reach storage.
    let mut conflicts = 0usize;
    poll_until("conflict edge surfaced", Duration::from_secs(15), || {
        conflicts += count_conflicts(&read_events(&daemon, session));
        (conflicts >= 1).then_some(())
    });
    assert_eq!(conflicts, 1, "the conflict fired once before the restart");
    let baseline = poll_until("baseline reached storage", Duration::from_secs(10), || {
        daemon
            .baseline_row()
            .filter(|row| row.contains("conflicting"))
    });
    let _ = baseline;

    // SIGKILL the adapter process out from under the supervisor → crash-restart.
    let pid1 = poll_until(
        "adapter running with a pid",
        Duration::from_secs(10),
        || adapter_pid(&daemon, session),
    );
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(pid1 as i32),
        nix::sys::signal::Signal::SIGKILL,
    )
    .expect("SIGKILL the adapter");

    // The supervisor restarts it with a NEW pid (default backoff ~1s), re-injecting
    // the persisted baseline.
    let pid2 = poll_until(
        "adapter restarted with a new pid",
        Duration::from_secs(20),
        || adapter_pid(&daemon, session).filter(|&p| p != pid1),
    );
    assert_ne!(pid1, pid2, "the adapter was crash-restarted");

    // Read across several more polls of the restarted child: the fake still reports
    // conflicting, but the injected baseline already says conflicting → NO re-fire.
    let watch_more = Instant::now() + Duration::from_secs(5);
    while Instant::now() < watch_more {
        conflicts += count_conflicts(&read_events(&daemon, session));
        std::thread::sleep(Duration::from_millis(400));
    }
    assert_eq!(
        conflicts, 1,
        "a real restart re-injects the persisted baseline and must not re-fire the conflict"
    );
}

// ==== ADR-0036: push wakes are per session =====================================

/// One PR, two sessions: the author watches it plainly, the reviewer with
/// `--push`. The head moves on the third poll. The bridge binds the adapter to
/// the PR's push topic as well as its own, so the push is stored, and only the
/// reviewer is subscribed to it. Both still hear the conflict.
#[test]
fn a_push_reaches_only_the_session_that_watched_with_push() {
    let daemon = Daemon::start();
    std::fs::write(
        daemon.gh_dir.path().join("pr.2"),
        r#"{"headRefOid":"080560882b0000000000000000000000000000bb","state":"OPEN","mergeable":"CONFLICTING","statusCheckRollup":[]}"#,
    )
    .unwrap();
    let watch = [
        "watch",
        "github-pr",
        "octocat/hello-world#42",
        "--interval",
        "1",
    ];
    assert_ok(&daemon.run_as("author", &watch), "watch without --push");
    let with_push = [&watch[..], &["--json", "--push"]].concat();
    let out = daemon.run_as("reviewer", &with_push);
    assert_ok(&out, "watch --push");
    assert_eq!(
        parse_json(&String::from_utf8_lossy(&out.stdout))["push_topic"],
        "github.pr-push.octocat/hello-world#42"
    );

    let heads = |events: &[serde_json::Value]| -> Vec<serde_json::Value> {
        events
            .iter()
            .filter(|e| e["body"]["edge"] == "head_changed")
            .cloned()
            .collect()
    };
    let mut reviewer = Vec::new();
    poll_until(
        "the reviewer heard the push",
        Duration::from_secs(20),
        || {
            reviewer.extend(read_events(&daemon, "reviewer"));
            (!heads(&reviewer).is_empty()).then_some(())
        },
    );
    let mut author = read_events(&daemon, "author");
    // A few more polls, to see that the push is published once and never
    // reaches the author.
    std::thread::sleep(Duration::from_secs(3));
    reviewer.extend(read_events(&daemon, "reviewer"));
    author.extend(read_events(&daemon, "author"));

    let pushes = heads(&reviewer);
    assert_eq!(pushes.len(), 1, "one push, one event: {pushes:?}");
    assert_eq!(pushes[0]["topic"], "github.pr-push.octocat/hello-world#42");
    assert_eq!(
        pushes[0]["body"]["head"],
        "080560882b0000000000000000000000000000bb"
    );
    assert!(
        heads(&author).is_empty(),
        "the author asked for no pushes: {author:?}"
    );
    assert_eq!(count_conflicts(&author), 1);
    assert_eq!(count_conflicts(&reviewer), 1);
}

// ==== github-review-requests through the bridge (design/03) =====================

/// A review-request watch runs the same adapter program in its other mode: the
/// request pending before the watch wakes nobody, the new one surfaces in `read`
/// once with its subject, the baseline reaches storage, and `unwatch` stops it.
#[test]
fn review_request_watch_wakes_once_per_new_request() {
    let daemon = Daemon::start();
    let session = "s1";

    let watched = daemon.run_as(
        session,
        &[
            "--json",
            "watch",
            "github-review-requests",
            "Octocat",
            "--interval",
            "1",
        ],
    );
    assert_ok(&watched, "watch github-review-requests");
    assert_eq!(
        parse_json(&String::from_utf8_lossy(&watched.stdout))["topic"],
        "github.review-requests.octocat",
        "the login is lowercased into one topic per person"
    );

    let requested = |events: &[serde_json::Value]| {
        events
            .iter()
            .filter(|e| e["body"]["edge"] == "review_requested")
            .cloned()
            .collect::<Vec<_>>()
    };
    let mut fired = Vec::new();
    poll_until("the new request surfaced", Duration::from_secs(15), || {
        fired.extend(requested(&read_events(&daemon, session)));
        (!fired.is_empty()).then_some(())
    });
    poll_until("baseline reached storage", Duration::from_secs(10), || {
        daemon
            .baseline_row()
            .filter(|row| row.contains("acme/api#7"))
    });
    let watch_more = Instant::now() + Duration::from_secs(3);
    while Instant::now() < watch_more {
        fired.extend(requested(&read_events(&daemon, session)));
        std::thread::sleep(Duration::from_millis(400));
    }
    assert_eq!(fired.len(), 1, "exactly one wake: {fired:?}");
    assert_eq!(fired[0]["topic"], "github.review-requests.octocat");
    assert_eq!(fired[0]["subject"]["text"], "review requested: acme/api#7");
    assert_eq!(
        fired[0]["subject"]["link"],
        "https://github.com/acme/api/pull/7"
    );

    let status = daemon.run_as(session, &["--json", "status"]);
    assert_ok(&status, "status");
    let status = parse_json(&String::from_utf8_lossy(&status.stdout));
    assert_eq!(status["watches"][0]["kind"], "github-review-requests");
    assert_eq!(status["watches"][0]["repo"], "octocat");

    assert_ok(
        &daemon.run_as(session, &["unwatch", "github-review-requests", "octocat"]),
        "unwatch github-review-requests",
    );
    poll_until("the adapter stopped", Duration::from_secs(10), || {
        adapter_pid(&daemon, session).is_none().then_some(())
    });
}

// ==== review-request filters through the bridge (ADR-0037) ======================

fn search_page(prs: &[(&str, u64)]) -> String {
    let items: Vec<serde_json::Value> = prs
        .iter()
        .map(|(repo, number)| {
            serde_json::json!({
                "number": number,
                "html_url": format!("https://github.com/{repo}/pull/{number}"),
                "repository_url": format!("https://api.github.com/repos/{repo}"),
                "pull_request": {},
            })
        })
        .collect();
    serde_json::json!({ "total_count": items.len(), "incomplete_results": false, "items": items })
        .to_string()
}

/// The filters reach the adapter's query and `status`; another session cannot
/// change them; the sole session can, which respawns the adapter, and the
/// requests the wider query newly sees were already pending, so they do NOT
/// wake (the baseline was taken under the old query).
#[test]
fn review_request_filters_narrow_the_query_and_a_change_fires_no_burst() {
    let daemon = Daemon::start();
    let gh_dir = daemon.gh_dir.path().to_path_buf();
    // The shared fake answers a direct-only search from `search-direct.*`.
    std::fs::write(
        gh_dir.join("search-direct.0"),
        search_page(&[("RelevanceAI/arg", 1)]),
    )
    .unwrap();
    // What the unfiltered query sees: the arg request, and two team requests
    // that were pending the whole time.
    std::fs::write(
        gh_dir.join("search.0"),
        search_page(&[("RelevanceAI/arg", 1), ("acme/api", 7), ("acme/api", 8)]),
    )
    .unwrap();
    std::fs::remove_file(gh_dir.join("search.1")).unwrap();

    let watched = daemon.run_as(
        "s1",
        &[
            "--json",
            "watch",
            "github-review-requests",
            "octocat",
            "--repo",
            "RelevanceAI/arg",
            "--direct-only",
            "--interval",
            "1",
        ],
    );
    assert_ok(&watched, "watch with filters");
    let filters = serde_json::json!({ "repos": ["relevanceai/arg"], "route": "direct" });
    assert_eq!(
        parse_json(&String::from_utf8_lossy(&watched.stdout))["filters"],
        filters,
        "the daemon echoes what it recorded"
    );
    let filtered_query =
        "q=is:pr is:open archived:false user-review-requested:octocat repo:relevanceai/arg";
    let args = || std::fs::read_to_string(gh_dir.join("search.args")).unwrap_or_default();
    poll_until(
        "the filtered query was sent",
        Duration::from_secs(15),
        || {
            args()
                .lines()
                .any(|arg| arg == filtered_query)
                .then_some(())
        },
    );
    let narrow = poll_until(
        "the filtered baseline reached storage",
        Duration::from_secs(10),
        || {
            daemon
                .baseline_row()
                .filter(|row| row.contains("user-review-requested"))
        },
    );
    // The no-burst check below only means something if the narrow set really
    // left acme/api out, so pin that the direct-only search got its own fixture.
    assert!(
        narrow.contains("RelevanceAI/arg#1") && !narrow.contains("acme/api"),
        "the narrow baseline holds only the direct arg request: {narrow}"
    );

    let status = daemon.run_as("s1", &["--json", "status"]);
    assert_ok(&status, "status");
    assert_eq!(
        parse_json(&String::from_utf8_lossy(&status.stdout))["watches"][0]["filters"],
        filters
    );
    let human = daemon.run_as("s1", &["status"]);
    assert!(
        String::from_utf8_lossy(&human.stdout)
            .contains("only=[--repo relevanceai/arg --direct-only]"),
        "{}",
        String::from_utf8_lossy(&human.stdout)
    );

    // Another session asking for other filters is refused, naming the current
    // ones, and is not subscribed.
    let refused = daemon.run_as("s2", &["watch", "github-review-requests", "octocat"]);
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains("--repo relevanceai/arg --direct-only"),
        "stderr: {stderr}"
    );

    // The sole session widens them: the adapter is respawned with the new query.
    assert_ok(
        &daemon.run_as(
            "s1",
            &[
                "watch",
                "github-review-requests",
                "octocat",
                "--interval",
                "1",
            ],
        ),
        "the sole session clears its filters",
    );
    let unfiltered_query = "q=is:pr is:open archived:false review-requested:octocat";
    poll_until(
        "the unfiltered query was sent",
        Duration::from_secs(15),
        || {
            (args()
                .lines()
                .filter(|arg| *arg == unfiltered_query)
                .count()
                >= 2)
                .then_some(())
        },
    );
    poll_until(
        "the re-taken baseline reached storage",
        Duration::from_secs(10),
        || {
            daemon
                .baseline_row()
                .filter(|row| row.contains("acme/api#8") && !row.contains("user-review"))
        },
    );
    let mut fired = read_events(&daemon, "s1");
    let watch_more = Instant::now() + Duration::from_secs(3);
    while Instant::now() < watch_more {
        fired.extend(read_events(&daemon, "s1"));
        std::thread::sleep(Duration::from_millis(400));
    }
    assert!(
        fired
            .iter()
            .all(|e| e["body"]["edge"] != "review_requested"),
        "requests already pending under the wider query must not wake: {fired:?}"
    );
}

#[test]
fn review_request_watch_refuses_at_me_before_reaching_the_bridge() {
    let daemon = Daemon::start();
    let out = daemon.run_as("s1", &["watch", "github-review-requests", "@me"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("gh api user"), "stderr: {stderr}");
}

//! Waking a Codex session (ADR-0038), through the real daemon and CLI.
//!
//! Codex is stood in for by the two things the bridge touches: a held lock file, which
//! is what a running session looks like, and a `codex` program on `MAILBOX_CODEX_BIN`
//! that records what it is asked to queue.

mod common;

use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use common::{Daemon, Env, mailbox_command};

const THREAD: &str = "01a2690f-d5c4-7953-abe8-3bb2fff475a0";
const SESSION: &str = "codex-01a2690f-d5c4-7953-abe8-3bb2fff475a0";

/// A bridge environment with a Codex home and a fake `codex` in it.
struct Codex {
    env: Env,
    home: PathBuf,
    bin: PathBuf,
}

impl Codex {
    fn new() -> Self {
        let env = Env::new();
        let home = env.db_path().with_file_name("codex-home");
        std::fs::create_dir_all(home.join("thread-writer-locks")).unwrap();
        let codex = Self {
            bin: home.join("fake-codex"),
            env,
            home,
        };
        // One record per call: the thread, the message, a separator.
        codex.set_codex(r#"printf '%s\n%s\n==\n' "$3" "$5" >> "$CODEX_HOME/queued""#);
        codex
    }

    /// Run `script` for each message. `queue --help`, which checks that the program works,
    /// answers without running it.
    fn set_codex(&self, script: &str) {
        self.set_codex_program(&format!(
            "[ \"$2\" = --help ] && {{ echo 'Usage: codex queue --thread <THREAD>'; exit 0; }}\n{script}"
        ));
    }

    fn set_codex_program(&self, script: &str) {
        let draft = self.home.join("fake-codex.draft");
        std::fs::write(&draft, format!("#!/bin/sh\n{script}\n")).unwrap();
        std::fs::set_permissions(&draft, std::fs::Permissions::from_mode(0o755)).unwrap();
        // Linux will not run a file that is open for writing, and a process another test is
        // starting could hold ours open. So `cp` writes it.
        let mut copy = std::process::Command::new("cp");
        assert!(
            copy.arg("-p")
                .args([&draft, &self.bin])
                .status()
                .unwrap()
                .success()
        );
    }

    fn start_daemon(&self) -> Daemon {
        self.start_daemon_seeing(&self.home, &self.bin)
    }

    fn start_daemon_seeing(&self, home: &Path, bin: &Path) -> Daemon {
        self.env.start_daemon_with(&[
            ("CODEX_HOME", home.as_os_str()),
            ("MAILBOX_CODEX_BIN", bin.as_os_str()),
            ("MAILBOX_SWEEP_INTERVAL_MS", "100".as_ref()),
            ("MAILBOX_INTEREST_TTL_MS", "300".as_ref()),
        ])
    }

    /// The thread is open in a running Codex for as long as the result lives.
    fn open_thread(&self) -> File {
        let lock = self.home.join(format!("thread-writer-locks/{THREAD}.lock"));
        let lock = File::create(lock).unwrap();
        lock.try_lock().unwrap();
        lock
    }

    fn command(&self, args: &[&str]) -> std::process::Command {
        let mut command = mailbox_command();
        command
            .args(args)
            .env("AGENT_MAILBOX_DB", self.env.db_path())
            .env("MAILBOX_CLAUDE_SESSIONS_DIR", self.env.sessions_dir())
            .env("CODEX_HOME", &self.home)
            .env("MAILBOX_CODEX_BIN", &self.bin)
            .env("RUST_LOG", "error");
        command
    }

    /// Run a command the way a Codex session's shell does.
    fn run(&self, args: &[&str]) -> Output {
        self.command(args)
            .env("CODEX_THREAD_ID", THREAD)
            .output()
            .unwrap()
    }

    fn run_json(&self, args: &[&str]) -> Value {
        let args = [&["--json"], args].concat();
        let out = self.run(&args);
        serde_json::from_slice(&out.stdout).unwrap_or_else(|e| panic!("{e}: {}", err(&out)))
    }

    /// Fire one of our hooks with the payload Codex sends.
    fn hook(&self, name: &str) {
        let mut child = self
            .command(&["harness", name, "--codex"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let payload = json!({
            "session_id": THREAD,
            "transcript_path": "/x/rollout.jsonl",
            "cwd": "/x",
            "hook_event_name": "SessionStart",
            "model": "m",
            "permission_mode": "bypassPermissions",
            "source": "startup",
        });
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(payload.to_string().as_bytes()).unwrap();
        drop(stdin);
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{}", err(&out));
        assert!(
            out.stdout.is_empty(),
            "Codex gives a hook's stdout to the model"
        );
    }

    /// Everything queued so far, as `codex queue` was told it.
    fn queued(&self) -> Vec<String> {
        std::fs::read_to_string(self.home.join("queued"))
            .unwrap_or_default()
            .split_terminator("\n==\n")
            .map(str::to_string)
            .collect()
    }

    fn unread_messages(&self) -> usize {
        self.run_json(&["read"])["events"].as_array().unwrap().len()
    }

    fn wake(&self) -> String {
        self.run_json(&["status"])["wake"]
            .as_str()
            .unwrap()
            .to_string()
    }
}

fn err(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// The running Codex exits. Not just a drop: a process another test is starting may share
/// the file, and the lock with it.
fn close_thread(running: File) {
    running.unlock().unwrap();
}

fn eventually(what: &str, check: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !check() {
        assert!(Instant::now() < deadline, "never happened: {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_message_to_an_idle_codex_session_is_queued_as_a_turn() {
    let codex = Codex::new();
    let _daemon = codex.start_daemon();
    let _running = codex.open_thread();
    codex.hook("session-start");

    codex.env.run_ok(
        &["send", SESSION, "--text", "the body", "--subject", "look"],
        "send",
    );

    eventually("the wake was queued", || !codex.queued().is_empty());
    assert_eq!(
        codex.queued(),
        [format!(
            "{THREAD}\n\
             [agent-mailbox] one new message from your inbox — from an unidentified sender: look\n\n\
             Run `mailbox read` to read it.\n\
             This is an automated notice from the agent-mailbox bridge. Your user did not type it."
        )]
    );
    let read = codex.run_json(&["read"]);
    assert_eq!(read["events"][0]["body"]["text"], "the body");
}

/// `codex queue` exits 0 for a thread nobody has open, and the message then runs as a
/// turn whenever it is next resumed. A lock file left by a kill must not look alive.
#[test]
fn nothing_is_queued_for_a_codex_session_that_is_not_running() {
    let codex = Codex::new();
    let daemon = codex.start_daemon();
    let running = codex.open_thread();
    codex.hook("session-start");
    close_thread(running);

    codex.env.run_ok(&["send", SESSION, "--text", "hi"], "send");

    assert_eq!(codex.unread_messages(), 1, "the mail is still there");
    // The wake is dealt with after `send` returns, and before the daemon exits.
    daemon.stop();
    assert_eq!(codex.queued(), Vec::<String>::new());
}

/// An adapter's unread output is dropped a few seconds after it exits. If storing an event
/// waited for `codex`, a stuck one would lose events for every subscriber.
#[test]
fn a_stuck_codex_costs_no_events() {
    let codex = Codex::new();
    codex.set_codex("exec sleep 60");
    let _daemon = codex.start_daemon();
    let _running = codex.open_thread();

    let out = codex.run(&[
        "watch",
        "stub",
        "demo",
        "--interval-ms",
        "1",
        "--count",
        "5",
    ]);
    assert!(out.status.success(), "{}", err(&out));

    let started = Instant::now();
    eventually("every event was stored", || {
        let history = codex.run_json(&["history", "--topic", "stub.demo"]);
        history["events"].as_array().unwrap().len() == 5
    });
    assert!(started.elapsed() < Duration::from_secs(9), "held up");
}

#[test]
fn a_codex_that_refuses_the_message_loses_the_wake_and_not_the_mail() {
    let codex = Codex::new();
    codex.set_codex("echo 'queue cannot contain more than 100 submissions' >&2; exit 1");
    let _daemon = codex.start_daemon();
    let _running = codex.open_thread();
    codex.hook("session-start");

    codex.env.run_ok(&["send", SESSION, "--text", "hi"], "send");

    assert_eq!(codex.unread_messages(), 1);
}

/// The bridge must never claim a wake it cannot deliver, and it is the DAEMON that
/// delivers. The calling session sees its own lock and its own `codex` in every case
/// here; only the daemon's view differs.
#[test]
fn a_codex_session_the_daemon_cannot_wake_is_told_so_and_refused() {
    let nowhere = Path::new("/nonexistent/codex");
    let codex = Codex::new();
    let _running = codex.open_thread();
    let other_home = codex.env.db_path().with_file_name("other-codex-home");
    std::fs::create_dir_all(other_home.join("thread-writer-locks")).unwrap();

    for (home, bin, verdict) in [
        (codex.home.as_path(), nowhere, "no-usable-codex"),
        (
            other_home.as_path(),
            codex.bin.as_path(),
            "other-codex-home",
        ),
        (nowhere, codex.bin.as_path(), "other-codex-home"),
    ] {
        let _daemon = codex.start_daemon_seeing(home, bin);
        assert_eq!(codex.wake(), verdict);

        let refused = codex.run(&["subscribe", "t.a"]);
        assert!(!refused.status.success(), "{verdict}");
        assert!(
            err(&refused).contains("nothing can wake"),
            "{}",
            err(&refused)
        );

        let doctor = codex.run(&["doctor", "--session", SESSION]);
        assert!(!doctor.status.success(), "{verdict} is a fault");
    }

    let _daemon = codex.start_daemon();
    // An npm install whose `node` is missing, and a version with no `queue` command. macOS
    // can take longer to start a new program for the first time than the check allows, so
    // none of these is settled at once.
    for script in ["exit 127", "echo 'Usage: codex [OPTIONS] [PROMPT]'"] {
        codex.set_codex_program(script);
        eventually(script, || codex.wake() == "no-usable-codex");
    }
    codex.set_codex("exit 0");
    eventually("it works again", || codex.wake() == "reachable");
    let accepted = codex.run(&["subscribe", "t.a"]);
    assert!(accepted.status.success(), "{}", err(&accepted));
}

#[test]
fn a_codex_thread_no_process_has_open_cannot_subscribe() {
    let codex = Codex::new();
    let _daemon = codex.start_daemon();

    let refused = codex.run(&["subscribe", "t.a"]);

    assert!(!refused.status.success());
    assert!(
        err(&refused).contains("No running Codex process"),
        "{}",
        err(&refused)
    );
}

#[test]
fn doctor_reports_codex_sessions_with_and_without_a_daemon() {
    let codex = Codex::new();
    let running = codex.open_thread();
    let verdict = || codex.run_json(&["doctor"])["sessions"][0]["reachability"].clone();

    assert_eq!(verdict(), "unknown", "only the daemon can say it works");
    let _daemon = codex.start_daemon();
    eventually("the daemon checked its codex", || verdict() == "reachable");

    close_thread(running);
    assert_eq!(verdict(), "gone");
    assert!(
        codex.run(&["doctor"]).status.success(),
        "an ended session is not a fault"
    );
}

/// A daemon from before Codex support is what an upgrade leaves running. One that says
/// nothing must not be taken for a yes, nor cost `doctor` a wait per session.
#[test]
fn a_daemon_that_cannot_answer_for_codex_is_never_a_yes() {
    let codex = Codex::new();
    let _running = codex.open_thread();
    let other = codex
        .home
        .join("thread-writer-locks/01a2690f-d5c4-7953-abe8-000000000002.lock");
    let other = File::create(other).unwrap();
    other.try_lock().unwrap();
    let socket = std::os::unix::net::UnixListener::bind(codex.env.socket_path()).unwrap();
    let answer = std::sync::Arc::new(std::sync::Mutex::new(Some(
        r#"{"version":1,"result":"error","message":"unknown variant `check_wake`"}"#,
    )));
    let says = answer.clone();
    std::thread::spawn(move || {
        let mut silent = Vec::new();
        for connection in socket.incoming() {
            let mut connection = connection.unwrap();
            // Closing with the request unread would reset the connection.
            let mut request = String::new();
            BufReader::new(&connection).read_line(&mut request).unwrap();
            match *says.lock().unwrap() {
                Some(line) => writeln!(connection, "{line}").unwrap(),
                None => silent.push(connection),
            }
        }
    });
    let verdicts = || {
        let report = codex.run_json(&["doctor"]);
        let sessions = report["sessions"].as_array().unwrap().clone();
        sessions
            .iter()
            .map(|s| s["reachability"].clone())
            .collect::<Vec<_>>()
    };

    assert_eq!(verdicts(), ["old-bridge", "old-bridge"]);

    *answer.lock().unwrap() = None;
    let started = Instant::now();
    assert_eq!(verdicts(), ["unknown", "unknown"]);
    assert!(
        started.elapsed() < Duration::from_millis(3500),
        "one wait, not two"
    );
}

/// The sweep reaps the watches of a session it believes dead, and a restart drops them.
/// Claude Code's registry has never heard of a Codex session, so both must ask Codex.
#[test]
fn a_codex_sessions_watch_lives_exactly_as_long_as_the_session() {
    let codex = Codex::new();
    let running = codex.open_thread();
    let watch = || codex.run_json(&["status"])["watches"][0].clone();
    {
        let _daemon = codex.start_daemon();
        let out = codex.run(&["watch", "stub", "demo", "--interval-ms", "60000"]);
        assert!(out.status.success(), "{}", err(&out));
        // Several TTLs, so an unrefreshed interest would be gone.
        std::thread::sleep(Duration::from_millis(1200));
        assert_eq!(watch()["state"], "running");
    }

    let _daemon = codex.start_daemon();
    eventually("the restart resumed the watch", || {
        watch()["state"] == "running" && watch()["interest"] == 1
    });

    close_thread(running);
    eventually("the sweep dropped the ended session's watch", || {
        watch()["state"] == "stopped"
    });
}

/// launchd gives the daemon 5 s to stop and then kills it, and a killed daemon would leave
/// the `codex` it started running.
#[test]
fn a_stuck_codex_neither_delays_a_stop_nor_outlives_it() {
    let codex = Codex::new();
    codex.set_codex(r#"echo $$ > "$CODEX_HOME/pid.tmp"; mv "$CODEX_HOME/pid.tmp" "$CODEX_HOME/pid"; exec sleep 60"#);
    let daemon = codex.start_daemon();
    let _running = codex.open_thread();
    codex.hook("session-start");
    codex.env.run_ok(&["send", SESSION, "--text", "hi"], "send");
    let pid = codex.home.join("pid");
    eventually("codex was started", || pid.exists());
    let pid: i32 = std::fs::read_to_string(pid)
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    let started = Instant::now();
    daemon.stop();

    assert!(started.elapsed() < Duration::from_secs(5));
    let pid = nix::unistd::Pid::from_raw(pid);
    eventually("codex is gone", || {
        nix::sys::signal::kill(pid, None).is_err()
    });
}

#[test]
fn a_codex_session_is_suspended_when_it_ends() {
    let codex = Codex::new();
    let _daemon = codex.start_daemon();
    let _running = codex.open_thread();
    codex.hook("session-start");
    assert_eq!(codex.run_json(&["status"])["subscription_count"], 1);

    codex.hook("cleanup");
    assert_eq!(codex.run_json(&["status"])["subscription_count"], 0);
}

/// An agent started from inside the other inherits its id. Guessing would let one
/// session consume the other's mail.
#[test]
fn a_caller_that_could_be_either_harness_is_refused() {
    let codex = Codex::new();
    let out = codex
        .command(&["--json", "read"])
        .env("CODEX_THREAD_ID", THREAD)
        .env("CLAUDE_CODE_SESSION_ID", "a-claude-session")
        .output()
        .unwrap();

    assert!(!out.status.success());
    let reply: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(reply["result"], "error");
    assert!(reply["message"].as_str().unwrap().contains("ambiguous"));
}

/// The whole setup, over a `hooks.json` another tool already uses, kept in a dotfiles
/// repo. That tool's hook must stay first: Codex ties the user's approval to position.
#[test]
fn install_hooks_codex_adds_to_a_symlinked_hooks_json_and_keeps_a_backup() {
    let codex = Codex::new();
    let existing = json!({ "hooks": { "SessionStart": [
        { "hooks": [{ "type": "command", "command": "/opt/rex/session-start.sh" }] }
    ]}});
    let tracked = codex.env.db_path().with_file_name("tracked-hooks.json");
    std::fs::write(&tracked, existing.to_string()).unwrap();
    let link = codex.home.join("hooks.json");
    std::os::unix::fs::symlink(&tracked, &link).unwrap();

    let install = || {
        let out = codex.run(&[
            "harness",
            "install-hooks",
            "--codex",
            "--mailbox-bin",
            "/opt/mailbox",
        ]);
        assert!(out.status.success(), "{}", err(&out));
        assert!(err(&out).contains("Hooks need review"), "{}", err(&out));
        std::fs::read_to_string(&tracked).unwrap()
    };

    let first = install();
    let hooks: Value = serde_json::from_str(&first).unwrap();
    let starts = &hooks["hooks"]["SessionStart"];
    assert_eq!(starts[0], existing["hooks"]["SessionStart"][0]);
    assert_eq!(
        starts[1]["hooks"][0]["command"],
        "/opt/mailbox harness session-start --codex"
    );
    assert_eq!(
        hooks["hooks"]["SessionEnd"][0]["hooks"][0]["command"],
        "/opt/mailbox harness cleanup --codex"
    );
    assert!(link.is_symlink(), "written through the link, not over it");
    let backup = tracked.with_file_name("tracked-hooks.json.bak");
    assert_eq!(
        std::fs::read_to_string(backup).unwrap(),
        existing.to_string()
    );

    assert_eq!(install(), first, "a second install changes nothing");
}

#[test]
fn the_codex_installers_write_only_where_codex_looks() {
    let codex = Codex::new();
    let user_home = codex.env.db_path().with_file_name("user-home");
    std::fs::create_dir(&user_home).unwrap();
    let run = |command: &str, codex_home: &Path| {
        let out = codex
            .command(&["harness", command, "--codex"])
            .env("AGENT_MAILBOX_HOME", &user_home)
            .env("CODEX_HOME", codex_home)
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", err(&out));
    };

    let no_codex = user_home.join("no-codex-here");
    run("install-hooks", &no_codex);
    assert!(!no_codex.exists(), "no Codex, so nothing is created");

    run("install-hooks", &codex.home);
    assert!(codex.home.join("hooks.json").is_file());

    run("install-skills", &codex.home);
    assert!(
        user_home
            .join(".agents/skills/agent-mailbox/SKILL.md")
            .is_file()
    );
    assert!(!user_home.join(".claude").exists());
}

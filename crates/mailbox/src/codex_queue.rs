//! Delivering a wake to a Codex session with `codex queue`
//! ([ADR-0038](../../docs/adr/0038-codex-queue-is-the-codex-wake-wire.md)).
//!
//! `codex queue --thread <id> --message <text>` stores the text in Codex's own queue.
//! The process that has the thread open starts a turn with it once the session is idle, so a wake sent mid-turn waits and never interrupts (measured on 0.166.0 and
//! 0.177.3).
//!
//! **Exit 0 does not mean the session is running.** Codex queues to an ended thread just
//! as happily, and the message then costs a turn whenever that thread is next resumed.
//! So [`crate::codex_wakes`] sends nothing to a thread that [`crate::codex_threads`]
//! reports ended.

use std::ffi::{OsStr, OsString};
use std::io::ErrorKind;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Child;

use mailbox_harness::home::ENV_CODEX_HOME;
use mailbox_protocol::CodexThreadId;

use crate::reminder::Reminder;

/// Names the `codex` binary outright. Nothing else is tried when it is set.
pub const ENV_CODEX_BIN: &str = "MAILBOX_CODEX_BIN";

/// How long one `codex queue` may take. It took 0.04 s when measured. The session's next wake
/// waits for it.
const QUEUE_TIMEOUT: Duration = Duration::from_secs(5);

/// How long [`CodexCli::check`] may take. Below the CLI's own wait for the answer.
const CHECK_TIMEOUT: Duration = Duration::from_secs(1);

/// How much is kept of what a command prints. Enough of stdout to hold `queue --help`
/// whole (1.6 kB on 0.166.0, 1.5 kB on 0.177.3); stderr goes in a log line.
const MAX_STDOUT_BYTES: usize = 16 * 1024;
const MAX_STDERR_BYTES: usize = 500;

/// How long to wait for the rest of it once the command has exited.
const OUTPUT_GRACE: Duration = Duration::from_millis(200);

/// Added to every Codex wake. Codex shows a queued message as if the user had typed it
/// and has no equivalent of Claude Code's "from another session" wrapper, so the text
/// has to say where it came from.
const PROVENANCE: &str =
    "This is an automated notice from the agent-mailbox bridge. Your user did not type it.";

/// A `codex` binary, and the home whose sessions it queues to.
#[derive(Debug, Clone)]
pub struct CodexCli {
    program: PathBuf,
    home: PathBuf,
    timeout: Duration,
}

/// The message was not queued, so the wake did not happen.
#[derive(Debug, thiserror::Error)]
pub enum CodexQueueError {
    #[error("no Codex home to queue to: neither CODEX_HOME nor HOME is set")]
    NoHome,

    #[error("no `codex` binary found; set {ENV_CODEX_BIN} to its absolute path")]
    NoBinary,

    #[error("could not run {}: {source}", program.display())]
    Spawn {
        program: PathBuf,
        source: std::io::Error,
    },

    #[error("`codex queue` failed ({status}): {stderr}")]
    Exit { status: ExitStatus, stderr: String },

    #[error("{} has no `queue` command; it is too old", program.display())]
    NoQueueCommand { program: PathBuf },

    #[error("`codex queue` did not finish within {after:?} and was killed")]
    Timeout { after: Duration },
}

impl CodexQueueError {
    /// Whether this `codex` will fail every time, so that nothing can be woken with it.
    /// Being slow, or the daemon being out of file descriptors, says nothing about that.
    pub fn is_permanent(&self) -> bool {
        match self {
            Self::NoHome | Self::NoBinary | Self::NoQueueCommand { .. } => true,
            // No code means a signal killed it, which is somebody else's doing.
            Self::Exit { status, .. } => status.code().is_some(),
            Self::Spawn { source, .. } => {
                matches!(
                    source.kind(),
                    ErrorKind::NotFound | ErrorKind::PermissionDenied
                ) || source.raw_os_error() == Some(nix::libc::ENOEXEC)
            }
            Self::Timeout { .. } => false,
        }
    }
}

impl CodexCli {
    /// The `codex` this process's environment leads to. Looked up per use, so installing
    /// Codex needs no daemon restart.
    pub fn find(home: Option<&Path>) -> Result<Self, CodexQueueError> {
        Ok(Self {
            home: home.ok_or(CodexQueueError::NoHome)?.to_path_buf(),
            program: find_program().ok_or(CodexQueueError::NoBinary)?,
            timeout: QUEUE_TIMEOUT,
        })
    }

    /// Queue `reminder` for `thread`.
    pub async fn queue(
        &self,
        thread: &CodexThreadId,
        reminder: &Reminder,
    ) -> Result<(), CodexQueueError> {
        let text = message(reminder);
        self.run(&["queue", "--thread", thread.as_str(), "--message", &text])
            .await
            .map(drop)
    }

    /// Whether this `codex` runs and has a `queue` command, queueing nothing.
    ///
    /// An executable file is not enough to promise a wake. An npm install's `codex`
    /// needs `node`, and an old one has no `queue`.
    pub async fn check(&self) -> Result<(), CodexQueueError> {
        let quick = Self {
            timeout: self.timeout.min(CHECK_TIMEOUT),
            ..self.clone()
        };
        // Codex takes a word it does not know for a prompt, prints its general help and
        // exits 0 (measured on 0.166.0), so the status alone proves nothing.
        if quick.run(&["queue", "--help"]).await?.contains("--thread") {
            Ok(())
        } else {
            Err(CodexQueueError::NoQueueCommand {
                program: self.program.clone(),
            })
        }
    }

    /// Run `codex` to its end and return the start of what it printed.
    async fn run(&self, args: &[&str]) -> Result<String, CodexQueueError> {
        let spawn_error = |source| CodexQueueError::Spawn {
            program: self.program.clone(),
            source,
        };
        let mut command = tokio::process::Command::new(&self.program);
        command
            .args(args)
            .env(ENV_CODEX_HOME, &self.home)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .kill_on_drop(true);
        if let Some(path) = path_with(&self.program, std::env::var_os("PATH")) {
            command.env("PATH", path);
        }
        let mut child = command.spawn().map_err(spawn_error)?;
        let mut group = GroupKill::of(&child);
        let mut stdout = child.stdout.take().expect("stdout is piped");
        let mut stderr = child.stderr.take().expect("stderr is piped");

        let (mut printed, mut complained) = (Vec::new(), Vec::new());
        let exited = tokio::time::timeout(self.timeout, async {
            // Read while waiting, or a full pipe would block the child.
            tokio::select! {
                status = child.wait() => status,
                _ = async { tokio::join!(
                    keep_first(&mut stdout, &mut printed, MAX_STDOUT_BYTES),
                    keep_first(&mut stderr, &mut complained, MAX_STDERR_BYTES),
                ) } => child.wait().await,
            }
        })
        .await;
        let status = match exited {
            Ok(status) => status.map_err(spawn_error)?,
            Err(_elapsed) => {
                return Err(CodexQueueError::Timeout {
                    after: self.timeout,
                });
            }
        };
        group.disarm();
        // Bounded, because something the command left running can hold the pipes open.
        let _ = tokio::time::timeout(OUTPUT_GRACE, async {
            tokio::join!(
                keep_first(&mut stdout, &mut printed, MAX_STDOUT_BYTES),
                keep_first(&mut stderr, &mut complained, MAX_STDERR_BYTES),
            )
        })
        .await;
        if status.success() {
            Ok(String::from_utf8_lossy(&printed).into_owned())
        } else {
            Err(CodexQueueError::Exit {
                status,
                stderr: String::from_utf8_lossy(&complained).trim().to_string(),
            })
        }
    }
}

/// Read `from` to its end, keeping the first `max` bytes in `kept`.
async fn keep_first(from: &mut (impl AsyncRead + Unpin), kept: &mut Vec<u8>, max: usize) {
    let mut chunk = [0; 1024];
    while let Ok(read @ 1..) = from.read(&mut chunk).await {
        let room = max.saturating_sub(kept.len());
        kept.extend_from_slice(&chunk[..read.min(room)]);
    }
}

/// Kills a child's whole process group if it is dropped before the child is reaped, so
/// neither a timeout nor a cancelled wake leaves anything running. An npm install's
/// `codex` is a script that runs the real binary, and killing the script alone would
/// leave that behind.
struct GroupKill(Option<Pid>);

impl GroupKill {
    fn of(child: &Child) -> Self {
        let pid = child.id().and_then(|pid| i32::try_from(pid).ok());
        Self(pid.map(Pid::from_raw))
    }

    /// Once the child is reaped its group id can be reused, so it must not be signalled.
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for GroupKill {
    fn drop(&mut self) {
        if let Some(group) = self.0 {
            // Already gone is fine.
            let _ = killpg(group, Signal::SIGKILL);
        }
    }
}

/// `path` with `program`'s own directory first. npm and nvm put `node` beside `codex`,
/// and launchd's `PATH` holds neither.
fn path_with(program: &Path, path: Option<OsString>) -> Option<OsString> {
    let path = path.unwrap_or_default();
    let beside = program.parent().map(Path::to_path_buf);
    std::env::join_paths(beside.into_iter().chain(std::env::split_paths(&path))).ok()
}

/// The text a Codex session receives. No `<cross-session-message>` envelope: that is a
/// Claude Code rendering feature, and Codex would show the tag as text.
fn message(reminder: &Reminder) -> String {
    format!("{}\n{PROVENANCE}", reminder.as_str().trim_end_matches('\n'))
}

fn find_program() -> Option<PathBuf> {
    locate(
        std::env::var_os(ENV_CODEX_BIN),
        std::env::var_os("PATH"),
        std::env::var_os("HOME").as_deref(),
        is_executable,
    )
}

/// The pure half of [`find_program`].
///
/// The fixed directories are for the daemon: launchd starts it with a `PATH` of
/// `/usr/bin:/bin:/usr/sbin:/sbin`, which holds no `codex`.
fn locate(
    override_bin: Option<OsString>,
    path: Option<OsString>,
    home: Option<&OsStr>,
    usable: impl Fn(&Path) -> bool,
) -> Option<PathBuf> {
    if let Some(bin) = override_bin.filter(|bin| !bin.is_empty()) {
        let bin = PathBuf::from(bin);
        return usable(&bin).then_some(bin);
    }
    let on_path = path.iter().flat_map(std::env::split_paths);
    let installed = ["/opt/homebrew/bin", "/usr/local/bin"].map(PathBuf::from);
    let in_home = home.map(|home| Path::new(home).join(".local/bin"));
    on_path
        .chain(installed)
        .chain(in_home)
        // A relative `PATH` entry would depend on the daemon's working directory.
        .filter(|dir| dir.is_absolute())
        .map(|dir| dir.join("codex"))
        .find(|bin| usable(bin))
}

fn is_executable(path: &Path) -> bool {
    std::fs::metadata(path)
        .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::time::Instant;

    pub(crate) fn thread() -> CodexThreadId {
        CodexThreadId::parse("01a2690f-d5c4-7953-abe8-3bb2fff475a0").unwrap()
    }

    fn reminder() -> Reminder {
        Reminder::from_test_text(
            "[agent-mailbox] one new message from t.a — it's \"$HOME\"\n\nRun `mailbox read` to read it.\n",
        )
    }

    /// An executable `file` holding `text`. `cp` writes it, because Linux will not run a file
    /// that is open for writing, and a process another test is starting could hold ours open.
    fn executable(file: &Path, text: &str) {
        let draft = file.with_extension("draft");
        std::fs::write(&draft, text).unwrap();
        std::fs::set_permissions(&draft, std::fs::Permissions::from_mode(0o755)).unwrap();
        let copied = std::process::Command::new("cp")
            .arg("-p")
            .args([&draft, file])
            .status();
        assert!(copied.unwrap().success());
    }

    /// A `codex` that runs `script`, in a directory the script can write to as `$HERE`.
    pub(crate) fn fake(dir: &Path, script: &str) -> CodexCli {
        let program = dir.join("codex");
        let text = format!("#!/bin/sh\nHERE='{}'\n{script}\n", dir.display());
        executable(&program, &text);
        CodexCli {
            program,
            home: dir.join("codex-home"),
            timeout: QUEUE_TIMEOUT,
        }
    }

    /// The whole command line, which is another program's interface. The message goes
    /// through as one argument, untouched by a shell.
    #[tokio::test]
    async fn runs_codex_queue_with_the_thread_the_message_and_the_home() {
        let dir = tempfile::TempDir::new().unwrap();
        let cli = fake(
            dir.path(),
            r#"printf '%s\n' "$CODEX_HOME" "$#" "$1" "$2" "$3" "$4" "$5" > "$HERE/argv""#,
        );

        cli.queue(&thread(), &reminder()).await.unwrap();

        assert_eq!(
            std::fs::read_to_string(dir.path().join("argv")).unwrap(),
            format!(
                "{}\n5\nqueue\n--thread\n01a2690f-d5c4-7953-abe8-3bb2fff475a0\n--message\n\
                 [agent-mailbox] one new message from t.a — it's \"$HOME\"\n\n\
                 Run `mailbox read` to read it.\n\
                 This is an automated notice from the agent-mailbox bridge. Your user did not type it.\n",
                dir.path().join("codex-home").display()
            )
        );
    }

    #[tokio::test]
    async fn a_refusal_is_an_error_carrying_what_codex_said() {
        let dir = tempfile::TempDir::new().unwrap();
        let cli = fake(
            dir.path(),
            "echo 'queue cannot contain more than 100 submissions' >&2; exit 1",
        );

        let error = cli.queue(&thread(), &reminder()).await.unwrap_err();

        assert!(matches!(error, CodexQueueError::Exit { .. }), "{error:?}");
        assert!(error.to_string().contains("more than 100"), "{error}");
    }

    #[tokio::test]
    async fn a_missing_binary_is_an_error() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut cli = fake(dir.path(), "");
        cli.program = dir.path().join("gone");

        let error = cli.queue(&thread(), &reminder()).await.unwrap_err();
        assert!(matches!(error, CodexQueueError::Spawn { .. }), "{error:?}");
    }

    /// Hangs, with a child of its own, whose pid it writes to `$HERE/child`.
    const HANG: &str =
        r#"sleep 60 & echo $! > "$HERE/child.tmp"; mv "$HERE/child.tmp" "$HERE/child"; wait"#;

    /// The pid [`HANG`] wrote, once it has.
    async fn child_of_the_hang(dir: &Path) -> Pid {
        let file = dir.join("child");
        let deadline = Instant::now() + Duration::from_secs(10);
        while !file.exists() {
            assert!(Instant::now() < deadline, "the fake codex never started");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Pid::from_raw(
            std::fs::read_to_string(file)
                .unwrap()
                .trim()
                .parse()
                .unwrap(),
        )
    }

    async fn assert_dies(child: Pid) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while nix::sys::signal::kill(child, None).is_ok() {
            assert!(Instant::now() < deadline, "the child was left running");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// An npm-installed `codex` runs the real one as a child, so both must go.
    #[tokio::test]
    async fn a_stuck_codex_is_killed_with_its_children() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut cli = fake(dir.path(), HANG);
        cli.timeout = Duration::from_secs(5);

        let (thread, reminder) = (thread(), reminder());
        let (queued, child) =
            tokio::join!(cli.queue(&thread, &reminder), child_of_the_hang(dir.path()));

        let error = queued.unwrap_err();
        assert!(
            matches!(error, CodexQueueError::Timeout { .. }),
            "{error:?}"
        );
        assert_dies(child).await;
    }

    /// The daemon shutting down drops the wake in progress.
    #[tokio::test]
    async fn a_cancelled_queue_leaves_nothing_running() {
        let dir = tempfile::TempDir::new().unwrap();
        let cli = fake(dir.path(), HANG);

        let queueing = tokio::spawn(async move { cli.queue(&thread(), &reminder()).await });
        let child = child_of_the_hang(dir.path()).await;
        queueing.abort();

        assert_dies(child).await;
    }

    /// The exit status is the answer. Something left holding stderr is not a failure.
    #[tokio::test]
    async fn a_helper_that_outlives_a_successful_queue_does_not_fail_it() {
        let dir = tempfile::TempDir::new().unwrap();
        let cli = fake(dir.path(), "sleep 8 &\nexit 0");

        let started = Instant::now();
        cli.queue(&thread(), &reminder()).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(4));
    }

    #[tokio::test]
    async fn a_flood_of_stderr_neither_blocks_nor_is_kept() {
        let dir = tempfile::TempDir::new().unwrap();
        let cli = fake(
            dir.path(),
            "head -c 300000 /dev/zero | tr '\\0' x >&2; exit 1",
        );

        match cli.queue(&thread(), &reminder()).await.unwrap_err() {
            CodexQueueError::Exit { stderr, .. } => assert_eq!(stderr.len(), MAX_STDERR_BYTES),
            other => panic!("{other:?}"),
        }
    }

    /// What each way of not working says about the next wake.
    #[tokio::test]
    async fn the_check_tells_a_codex_that_cannot_work_from_a_slow_one() {
        let dir = tempfile::TempDir::new().unwrap();
        // A new program can be slow to start the first time on macOS.
        let settled = async |script: &str| {
            let cli = fake(dir.path(), script);
            loop {
                match cli.check().await {
                    Err(CodexQueueError::Timeout { .. }) => {}
                    settled => return settled,
                }
            }
        };

        // The first line of the real help (0.166.0), then the general help it prints
        // instead for a command it does not know.
        settled("echo 'Usage: codex queue [OPTIONS] --thread <THREAD> --message <TEXT>'")
            .await
            .unwrap();
        for hopeless in ["echo 'Usage: codex [OPTIONS] [PROMPT]'", "exit 127"] {
            let error = settled(hopeless).await.unwrap_err();
            assert!(error.is_permanent(), "{error:?}");
        }

        let killed = settled("kill -9 $$").await.unwrap_err();
        assert!(!killed.is_permanent(), "{killed:?}");
        let slow = fake(dir.path(), "exec sleep 60").check().await.unwrap_err();
        assert!(!slow.is_permanent(), "{slow:?}");
    }

    #[test]
    fn running_out_of_descriptors_does_not_make_codex_unusable() {
        let spawn = |errno| CodexQueueError::Spawn {
            program: "/x/codex".into(),
            source: std::io::Error::from_raw_os_error(errno),
        };
        for errno in [nix::libc::ENOENT, nix::libc::EACCES, nix::libc::ENOEXEC] {
            assert!(spawn(errno).is_permanent(), "{errno}");
        }
        for errno in [nix::libc::EMFILE, nix::libc::EAGAIN] {
            assert!(!spawn(errno).is_permanent(), "{errno}");
        }
    }

    /// An npm `codex` starts with `#!/usr/bin/env node`, and the daemon's `PATH` has no
    /// `node`. The one it needs sits beside it.
    #[tokio::test]
    async fn a_codex_script_finds_the_interpreter_beside_it() {
        let dir = tempfile::TempDir::new().unwrap();
        let cli = fake(dir.path(), "");
        let cli_file = dir.path().join("codex");
        executable(&cli_file, "#!/usr/bin/env agent-mailbox-test-node\n");
        let error = cli.queue(&thread(), &reminder()).await.unwrap_err();
        assert!(matches!(error, CodexQueueError::Exit { .. }), "{error:?}");

        executable(
            &dir.path().join("agent-mailbox-test-node"),
            "#!/bin/sh\nexit 0\n",
        );
        cli.queue(&thread(), &reminder()).await.unwrap();
    }

    fn locate_among(
        existing: &[&str],
        override_bin: Option<&str>,
        path: Option<&str>,
    ) -> Option<PathBuf> {
        locate(
            override_bin.map(OsString::from),
            path.map(OsString::from),
            Some(OsStr::new("/home/u")),
            |candidate| existing.iter().any(|bin| Path::new(bin) == candidate),
        )
    }

    #[test]
    fn codex_is_found_under_launchds_minimal_path() {
        let launchd = Some("/usr/bin:/bin:/usr/sbin:/sbin");
        for bin in [
            "/opt/homebrew/bin/codex",
            "/usr/local/bin/codex",
            "/home/u/.local/bin/codex",
        ] {
            assert_eq!(locate_among(&[bin], None, launchd), Some(bin.into()));
        }
        assert_eq!(locate_among(&[], None, launchd), None);
    }

    #[test]
    fn path_wins_over_the_fixed_places_and_the_override_over_everything() {
        let both = ["/custom/codex", "/opt/homebrew/bin/codex", "/mine/codex"];
        assert_eq!(
            locate_among(&both, None, Some("/custom")),
            Some("/custom/codex".into())
        );
        assert_eq!(
            locate_among(&both, Some("/mine/codex"), Some("/custom")),
            Some("/mine/codex".into())
        );
        assert_eq!(
            locate_among(&both, Some("/typo/codex"), Some("/custom")),
            None,
            "a wrong override is a fault to report, not a reason to run another codex"
        );
    }

    #[test]
    fn a_relative_path_entry_is_not_used() {
        assert_eq!(locate_among(&["bin/codex"], None, Some("bin")), None);
    }
}

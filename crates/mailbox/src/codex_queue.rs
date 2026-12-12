//! Delivering a wake to a Codex session with `codex queue`
//! ([ADR-0038](../../docs/adr/0038-codex-queue-is-the-codex-wake-wire.md)).
//!
//! `codex queue --thread <id> --message <text>` stores the text in Codex's own queue.
//! The process that has the thread open starts a turn with it as soon as the session is
//! idle, so a wake sent mid-turn waits and never interrupts (measured on 0.166.0 and
//! 0.177.3).
//!
//! **Exit 0 does not mean the session is running.** Codex queues to an ended thread just
//! as happily, and the message then costs a turn whenever that thread is next resumed.
//! So [`crate::wake`] delivers only to a thread [`crate::codex_threads`] reports live.

use std::ffi::{OsStr, OsString};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;

use mailbox_harness::home::ENV_CODEX_HOME;
use mailbox_protocol::CodexThreadId;

use crate::reminder::Reminder;

/// Names the `codex` binary outright. Nothing else is tried when it is set.
pub const ENV_CODEX_BIN: &str = "MAILBOX_CODEX_BIN";

/// How long one `codex queue` may take. It took 0.04 s when measured. The publish that
/// caused the wake waits for it, so this bounds how long a stuck one holds that up.
const QUEUE_TIMEOUT: Duration = Duration::from_secs(5);

/// How much of a failed command's stderr goes in the error.
const MAX_STDERR_CHARS: usize = 500;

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

    #[error("`codex queue` did not finish within {after:?} and was killed")]
    Timeout { after: Duration },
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
        let spawn_error = |source| CodexQueueError::Spawn {
            program: self.program.clone(),
            source,
        };
        let child = tokio::process::Command::new(&self.program)
            .args(["queue", "--thread", thread.as_str(), "--message"])
            .arg(message(reminder))
            .env(ENV_CODEX_HOME, &self.home)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            // An npm install's `codex` is a script that runs the real binary, so a
            // timeout has to kill the group and not just the process we started.
            .process_group(0)
            .kill_on_drop(true)
            .spawn()
            .map_err(spawn_error)?;
        let group = child.id().and_then(|pid| i32::try_from(pid).ok());

        match tokio::time::timeout(self.timeout, child.wait_with_output()).await {
            Ok(Ok(output)) if output.status.success() => Ok(()),
            Ok(Ok(output)) => Err(CodexQueueError::Exit {
                status: output.status,
                stderr: String::from_utf8_lossy(&output.stderr)
                    .trim()
                    .chars()
                    .take(MAX_STDERR_CHARS)
                    .collect(),
            }),
            Ok(Err(source)) => Err(spawn_error(source)),
            Err(_elapsed) => {
                if let Some(group) = group {
                    // Already gone is fine.
                    let _ = killpg(Pid::from_raw(group), Signal::SIGKILL);
                }
                Err(CodexQueueError::Timeout {
                    after: self.timeout,
                })
            }
        }
    }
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
mod tests {
    use super::*;
    use std::time::Instant;

    fn thread() -> CodexThreadId {
        CodexThreadId::parse("01a2690f-d5c4-7953-abe8-3bb2fff475a0").unwrap()
    }

    fn reminder() -> Reminder {
        Reminder::from_test_text(
            "[agent-mailbox] one new message from t.a — it's \"$HOME\"\n\nRun `mailbox read` to read it.\n",
        )
    }

    /// A `codex` that runs `script`, in a directory the script can write to as `$HERE`.
    fn fake(dir: &Path, script: &str) -> CodexCli {
        let program = dir.join("codex");
        std::fs::write(
            &program,
            format!("#!/bin/sh\nHERE='{}'\n{script}\n", dir.display()),
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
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

    /// The publisher is waiting, so a stuck `codex` must be cut off, along with
    /// anything it started: an npm-installed `codex` runs the real one as a child.
    #[tokio::test]
    async fn a_stuck_codex_is_killed_with_its_children() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut cli = fake(
            dir.path(),
            r#"sleep 60 & echo $! > "$HERE/child.tmp"; mv "$HERE/child.tmp" "$HERE/child"; wait"#,
        );
        cli.timeout = Duration::from_millis(1500);

        let started = Instant::now();
        let error = cli.queue(&thread(), &reminder()).await.unwrap_err();

        assert!(
            matches!(error, CodexQueueError::Timeout { .. }),
            "{error:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(20));
        let child: i32 = std::fs::read_to_string(dir.path().join("child"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while nix::sys::signal::kill(Pid::from_raw(child), None).is_ok() {
            assert!(Instant::now() < deadline, "the child outlived the timeout");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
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

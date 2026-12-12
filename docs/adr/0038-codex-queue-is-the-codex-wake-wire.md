# ADR-0038: `codex queue` is the Codex wake wire

- Status: Proposed
- Date: 2026-12-12
- Builds on: [ADR-0021](0021-delete-the-sentinel-fallback.md) (one wake wire, no
  fallback), [ADR-0022](0022-the-wake-carries-a-subject.md) (pointer, not payload),
  [ADR-0024](0024-status-reports-the-wake-verdict.md) (one wake verdict),
  [ADR-0026](0026-suspend-watches-on-session-end.md) (suspend on end, restore on resume)
- Supersedes: the "Codex has no wake" statements in ADR-0001 and ADR-0021

## Context

Arg Code runs Codex sessions beside Claude Code ones, and the bridge could not reach
them. A message to a Codex session was refused, and a Codex session that subscribed to
anything waited forever.

Codex now has a command that does what Claude Code's inbox socket does:

```bash
codex queue --thread <thread id> --message <text>
```

It stores the text in Codex's own queue. The process that has the thread open starts a
turn with it once the session is idle.

### What was measured

All on 2026-12-12, on macOS, with an isolated `CODEX_HOME` and a local fake model
provider. "Both" means Codex 0.166.0 and 0.177.3.

| Question | Result |
|---|---|
| Does it wake an idle session? | Yes, both. On 0.166.0 the turn started 0.7 to 9.5 s after the message was queued (8 sends). That looks like a poll every 10 s or so (inferred). It worked for a `workspace-write` session too (0.166.0) |
| How long does the command take? | 0.044 s (0.166.0), with launchd's `PATH`, no terminal and cwd `/` |
| A send mid-turn? | Waits, then runs as its own turn, in order. The running turn is not interrupted. Tried while the model was replying (both) and during a tool call (0.166.0) |
| A send to an **ended** session? | **Exits 0.** The message stays queued (0.166.0) |
| A send to an unknown thread? | Exits 1, `no rollout found for thread id` (0.166.0) |
| A 101st queued message? | Exits 1, `queue cannot contain more than 100 submissions` (0.166.0) |
| What shows a session is running? | Its process holds a `flock` on `$CODEX_HOME/thread-writer-locks/<thread id>.lock`. A clean exit removes the file. `kill -9` leaves the file and drops the lock |
| What does `codex` do with a command it does not know? | Takes it for a prompt. `codex nosuchcommand --help` prints the general help and exits 0 (0.166.0) |
| What does a held lock do to another Codex? | It will not open the thread: "This conversation is open in another app" (0.166.0) |
| Can that lock be read without taking it? | On macOS, yes: `fcntl(F_GETLK)` reports it. It does not give the holder's pid |
| What does a command run by Codex see? | `CODEX_THREAD_ID`. It also sees a `CLAUDE_CODE_SESSION_ID` that Codex itself inherited |
| Which hooks fire? | `SessionStart` on the **first turn**, not at launch. `SessionEnd` on `/quit`. Both carry the thread id as `session_id` |
| Can a sandboxed Codex reach the bridge? | Not by default: under `workspace-write` and `read-only` the socket connection fails. With `sandbox_workspace_write.network_access=true` it works (0.166.0). Hooks run outside the sandbox |

## Decision

### 1. The daemon wakes a Codex session by running `codex queue`

The process that commits the event runs the command, as it writes the inbox socket for
Claude Code. There is no other process between them and no second way to try. The session
id says which wire to use, so neither wire is a fallback for the other.

**A publish does not wait for `codex`.** An adapter's events are stored one at a time, and
what it has written but we have not read is dropped 5 seconds after it exits. If each event
waited for a `codex` that hangs, events would be lost, for Claude Code subscribers too. So
a publish only says that a session has mail, and each session has a task that wakes it.

**What a wake says is read from the store when it is sent**, not when the event was
published. While one is waiting it covers everything published since, so a session has at
most one wake waiting. A session that has read its mail by then is not woken. Otherwise a
`codex` that hangs and recovers would run a turn for every event in between, most of them
about mail already read.

- The command gets 5 seconds. Then its whole process group is killed, because an npm
  install's `codex` is a script that runs the real binary.
- At most 8 wakes run at once.
- A missing binary, a non-zero exit and a timeout are each logged at `warn` with the
  session and the reason. The event is durable, so the session's next `read` still
  returns it.
- Shutdown waits for wakes in progress, and logs the sessions it gave up on. All of
  shutdown now gets 4 seconds, because launchd kills the daemon after 5 (the `exit timeout`
  of the live service, macOS 26), and a killed daemon would leave a hung `codex` running.

`codex` is looked for in `MAILBOX_CODEX_BIN`, then `PATH`, then `/opt/homebrew/bin`,
`/usr/local/bin` and `~/.local/bin`. The fixed places are there because launchd's `PATH`
holds none of them. A set `MAILBOX_CODEX_BIN` that does not work is a fault, and nothing
else is tried. It runs with its own directory first on `PATH`, because npm and nvm put the
`node` it needs there.

### 2. A Codex session's id says it is Codex: `codex-<thread id>`

Both harnesses identify sessions by a bare UUID, so an id alone does not say how to wake
its owner. The bridge's id for a Codex session is therefore `codex-` and the thread id,
and its inbox is `agent.codex-<thread id>`. `SessionId::harness()` parses it back, so
nothing has to record a session's harness separately, and the database needs no change.

The id is only ever built from something that is Codex's own:

- The hooks pass `--codex`, which our installer writes, because the two payloads look
  alike.
- The CLI reads `CODEX_THREAD_ID`, next to `CLAUDE_CODE_SESSION_ID`.

**When both variables are set, every command that uses the caller's identity is
refused**, and the message says which one to drop. It happens when one agent starts the
other. Guessing wrong would hand one session the other's mail, and `read` consumes it.

`mailbox send <bare thread id>` is refused too, naming the `codex-` address if that
session is registered. It is not rewritten, because a Claude Code session could have that
UUID.

### 3. A held lock is what "running" means

The bridge asks the kernel whether the thread's lock is held. That is the same kind of
evidence as the process table (ADR-0017): the kernel ends it when the process dies. The
lock *file* proves nothing and is never used as evidence.

The check must not take the lock, even for a moment. Codex refuses to open a thread whose
lock another Codex holds, so ours would probably stop it too (inferred). So macOS uses
`F_GETLK` and Linux reads `/proc/locks`.

Liveness has three answers: live, not live, and unknown. It is read per harness, so an
unreadable Codex directory says nothing about Claude Code sessions, or the reverse.

| Reader | Live | Not live | Unknown |
|---|---|---|---|
| Wake | queue it | send nothing, and log it | queue it, and warn that it is unproven |
| TTL sweep | keep the watches | let them age out | keep the watches |
| Startup resume | start the watch | stop it | start the watch |
| Retry of a failed watch | retry it | leave it | retry it |

A session that is not live gets nothing because `codex queue` would accept the message,
and it would run as a stale turn at the next resume. An unknown one is queued anyway: a
stale turn costs less than a live session that is never told. For the same reason a
restart now starts the watches of unknown sessions, and the sweep retries their failed
ones, Claude Code's included. They used to be left, and nothing started them later. This
amends ADR-0010 and ADR-0011.

### 4. The daemon answers whether a Codex session can be woken

The daemon runs `codex`, with its own `PATH` and its own `CODEX_HOME`. The session may
see a binary or a home that the daemon does not. So `status`, `doctor`, `subscribe` and
`watch` ask the daemon (a new `check_wake` request) and combine its answer with whether they
see the session running themselves. The daemon runs `codex queue --help` before it says yes,
because a file that exists may not run, and an old `codex` may have no `queue`. It looks for
`--thread` in the help, since an old `codex` would exit 0 as well:

| Verdict | Meaning |
|---|---|
| `reachable` | The daemon sees the session running and its `codex` works |
| `no-usable-codex` | The daemon found no `codex`, or one that failed the check |
| `other-codex-home` | We see the session running, and the daemon looks in another home |
| `old-bridge` | The daemon predates this ADR |
| `gone` | Nobody has the thread open |
| `unknown` | The locks could not be read, no daemon answered, or the check did not finish in a second |

The middle three are faults, each with its own remedy. `subscribe` and `watch` refuse on
them, and on `gone`. They do not refuse on `unknown`: being slow is not proof. The `SessionStart` hook has nobody to refuse, so it logs a fault to
`harness.log`. `doctor` still works without a daemon, and then calls a running Codex
session `unknown`.

### 5. The wake is the same text, with no envelope and one more line

```text
[agent-mailbox] one new message from your inbox — from an unidentified sender: PR 42 is ready

Run `mailbox read` to read it.
This is an automated notice from the agent-mailbox bridge. Your user did not type it.
```

`<cross-session-message>` is a Claude Code feature (ADR-0033), and Codex would show it as
text. Codex shows a queued message in full, exactly as if the user had typed it. The last
line is there because nothing else tells the model that the user did not.

### 6. Setup is the same two commands with `--codex`

`install-hooks --codex` adds our two hooks to `$CODEX_HOME/hooks.json`, through the same
merge as `settings.json`. Codex records the user's approval of a hook under its
**position** in the file, with a hash. So ours go after the ones already there, and a
re-install puts them back where they were. Measured on 0.166.0: after installing over
another tool's approved hook, Codex asked about our two and not about that one. Changing
only the path in one of ours made it ask about that one again.

Codex skips a new hook until the user approves it, so the command says so.

`install-skills --codex` writes `~/.agents/skills`. Codex 0.166.0 also loads
`$CODEX_HOME/skills`, but only the first is in its documentation.

## Consequences

- `mailbox send`, and every watch, reaches an idle Codex session.
- A burst of N publishes during one Codex turn costs up to N more turns, as each queued
  message is its own turn. The bridge merges only wakes that `codex` has not taken yet.
- **A session cannot be messaged before its first turn**, because that is when Codex runs
  `SessionStart`. That covers one opened with no prompt, and one just resumed.
- **A session can be running with nobody looking at it.** Wakes then run turns no pane
  shows. Two cases were seen:
  - Plain `codex` can run its threads in a shared background server. After `/quit` that
    server kept the thread for about a minute before it ended the session (one
    observation, 0.166.0). A pane that was killed also left its thread open, and a
    message to it ran (0.177.3).
  - After `/clear`, the old thread was still open (0.166.0). Its watches still wake it.
- A session that ends with wakes still queued runs them all when it is next resumed, up to
  Codex's limit of 100. A burst of mail just before a `kill -9` is the bad case (inferred).
- A wake waiting for a stuck `codex` is lost if the daemon is killed. The mail is not: it
  surfaces on the session's next `read`, or is named in its next wake.
- A daemon that uses another `CODEX_HOME` than a session sees that session as ended. It
  sends no wakes, and the sweep suspends its watches. `status` and `doctor` run by the
  session say `other-codex-home`; the daemon's log can only say the session is not open in
  its own home.
- The bridge now depends on a Codex internal, the lock file's path. If Codex moves the
  directory, every session reads `unknown`: wakes are still sent, and watches of killed
  sessions are never reaped. If it keeps the directory and stops using it, sessions read
  `gone`, and `subscribe` refuses.

### Not tested

- A session the Arg app itself launched. Its flags were tested
  (`-c 'tui.terminal_title=…' --yolo -- <prompt>`), in a terminal, with an isolated home.
- A real model. Every turn came from the fake provider, so whether a model acts on the
  wake was not seen.
- Linux with a real Codex. The `/proc/locks` reading has tests, and CI runs them. CI does
  not run on macOS, so the `F_GETLK` reading is tested only on a developer's machine.
- An npm install of Codex. That its `codex` needs `node` is from general knowledge; the
  test uses a stand-in script.
- `codex exec`, Codex subagent threads, and `--remote`.
- Whether processes other than shell commands, such as MCP servers, get `CODEX_THREAD_ID`.
  One that lacks it, in a Codex started by Claude Code, would act as the Claude session.

## Alternatives considered

- **Write Codex's queue database directly.** It saves a process per wake. The schema is
  internal, and the command is the public way in.
- **Codex's app server protocol.** A session launched with Arg's flags does not use the
  shared server (measured on 0.166.0), so it would miss those.
- **Store the harness in a column.** The wrong id for the right harness would still be
  representable, and every place that takes a session id would need the pair.
- **Recognise Codex ids by their UUID version.** The thread ids seen were version 7 and
  the Claude Code ids version 4. Nothing promises either.
- **Queue without checking the lock.** Exit 0 would be logged as a delivered wake for a
  session that ended yesterday.
- **Wait for `codex` inside the publish**, or keep one queue of wakes for all sessions. A
  stuck `codex` would hold up events in the first, and other sessions in the second.
- **Merge wakes that Codex has already queued.** The bridge cannot see whether a queued
  message has been consumed, and earlier merging lost wakes (ADR-0008).

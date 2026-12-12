# Usage: install → hooks → the four-verb loop → agent-to-agent messaging

This is the get-it-running guide for **agent-mailbox**: how to build and install
it, wire the Claude Code hooks, run the agent-facing loop, and check state as a
human. It assumes nothing beyond a stable Rust toolchain and (for GitHub
watching) the `gh` CLI.

New to the design? Read [01-wake](01-wake.md) for *why* the
loop is shaped this way. This doc is the *how*.

---

## 1. Install

### Homebrew (the short way)

```bash
brew install mikey-relevanceai/tap/mailbox
```

That installs all three binaries co-located in Homebrew's `bin` — the layout
**Co-location matters** below explains. It also pulls in `gh`, which the
github-pr adapter shells out to and cannot work without.

Then the two setup commands — `brew` runs neither for you, because both write to
`~/.claude`, outside Homebrew's prefix:

```bash
mailbox harness install-skills
mailbox harness install-hooks --mailbox-bin "$(brew --prefix)/opt/mailbox/bin/mailbox"
```

**Pass `--mailbox-bin` exactly as shown.** `install-hooks` bakes an absolute path
into `settings.json`, and `$(brew --prefix)/opt/mailbox/bin` is the one Homebrew
re-points on upgrade. The versioned path behind it is deleted by `brew upgrade`,
which would leave the `SessionStart` hook pointing at a binary that is gone — and
that failure is silent and partial: peers can no longer address the session while
topic wakes carry on working ([ADR-0025](adr/0025-hooks-point-at-a-stable-path.md)).
`brew info mailbox` prints the same command back at you.

Then start the daemon as a login service ([ADR-0034](adr/0034-brew-services-runs-the-daemon.md)):

```bash
brew services start mikey-relevanceai/tap/mailbox
```

`brew install` cannot do this step for you. Homebrew gives a formula no way to start
its own service, so the formula declares one and you start it, once. From then on it
starts at login and restarts if it dies. On macOS it is a LaunchAgent, on Linux a
systemd user unit. Its log is `$(brew --prefix)/var/log/mailbox.log`, and
`brew services info mailbox` shows its state. Read
[Run the daemon as a service](#run-the-daemon-as-a-service) before starting it if
something else already runs `mailbox serve` on this machine.

#### Upgrading

```bash
brew upgrade mailbox
brew services restart mailbox   # only if you run the brew service; see below
mailbox harness install-skills
mailbox harness install-hooks --mailbox-bin "$(brew --prefix)/opt/mailbox/bin/mailbox"
```

`brew upgrade` does **not** restart the service, so the old daemon keeps running the
old code, and keeps the lock, until you restart it. Run `brew services restart` only
if you started the daemon with `brew services start`. On a service that was never
started, `restart` starts it and registers it for login. If your daemon runs some
other way, that second daemon then loops on the lock. In that case restart your own
daemon instead, or move to the service first
([Moving to `brew services`](#moving-to-brew-services-from-a-hand-made-daemon)). Run `install-skills` because the
skill is embedded in the binary and an upgrade can change it. Run `install-hooks`
because the re-run sweeps hooks that newer versions retired. The hook path itself
survives the upgrade, because it is the `opt` path.

### From source

From the repo root:

```bash
cargo build --release
```

That produces four binaries in `target/release/`:

| Binary | Role |
|---|---|
| `mailbox` | the bridge CLI + daemon (the one entry point) |
| `mailbox-stub-adapter` | reference adapter (synthetic edges; for the demo/tests) |
| `mailbox-github-pr-adapter` | the GitHub poller: one PR, or one user's review requests ([design/03](design/03-review-request-watch.md)) |
| `mailbox-slack-adapter` | the Slack channel/thread poller ([design/02](design/02-slack-watch.md)) and bot listener ([design/04](design/04-slack-bot-watch.md)) |

### Put them on your PATH (co-located)

Install the four binaries **into the same directory** — e.g. `~/.local/bin` or
`/usr/local/bin`:

```bash
install -m755 target/release/mailbox \
              target/release/mailbox-stub-adapter \
              target/release/mailbox-github-pr-adapter \
              target/release/mailbox-slack-adapter \
              ~/.local/bin/
```

**Co-location matters.** When the daemon needs to spawn an adapter it resolves
the binary in this order (see `crates/mailbox/src/resolver.rs`):

1. an absolute-path env override —
   `MAILBOX_STUB_ADAPTER_BIN` / `MAILBOX_GH_ADAPTER_BIN` (mostly for tests/dev);
2. the adapter **beside the running `mailbox` binary** (the normal install);
3. the bare binary name on `PATH`.

So if `mailbox` and the two adapters live in the same directory, watches Just
Work with no extra configuration. The github-pr adapter also shells out to `gh`,
overridable via `MAILBOX_GH_BIN` (tests point it at a fake).

### Confirm which build you installed

```bash
mailbox --version        # e.g. mailbox 0.1.0 (git 6b5e56b77ca2, 2026-07-14)
```

The commit hash is baked in at build time, so after a rebuild-and-reinstall you
can check the installed binary matches the source you built from (a `-dirty`
suffix means it was built from an uncommitted tree). The running daemon also logs
its version on the `bridge serving` startup line.

> **macOS `Killed: 9` after reinstalling?** On Apple Silicon a locally-built binary
> can be SIGKILLed on launch after an in-place reinstall (a code-signature-cache
> quirk, not a bug). Fix it with `codesign --force -s - ~/.local/bin/mailbox`, or
> avoid it by installing to a fresh inode (`rm -f` the target first). See
> [05-release](05-release.md#macos-killed-9-after-a-local-reinstall).

### Bump the version

The whole workspace shares one version (`[workspace.package] version` in the root
`Cargo.toml`, inherited by every crate). Bump it in one step:

```bash
scripts/bump-version.sh patch      # 0.1.0 -> 0.1.1  (also minor | major | X.Y.Z)
scripts/bump-version.sh minor --tag  # bump, sync Cargo.lock, commit + tag vX.Y.Z
```

Without `--tag` it edits `Cargo.toml`/`Cargo.lock` and prints the commit/tag
commands so you can review the diff first. The new number then shows in
`mailbox --version` after a rebuild.

### Where state lives

The daemon keeps everything under one directory (default
`~/.agent-mailbox/`, override with `AGENT_MAILBOX_DB` for the full DB path or
`AGENT_MAILBOX_HOME` for the parent):

| File | What |
|---|---|
| `mailbox.db` | the durable SQLite topic log, subscriptions, cursors, watches |
| `mailbox.sock` | the user-scoped Unix socket clients connect to (`0600`) |
| `mailbox.lock` | the daemon's exclusive `flock` (single-writer guard) |
| `harness.log` | the hooks' decisions (kept off stderr so wakes stay clean) |

Nothing else is written per session. The wake path reads Claude Code's own registry
(`~/.claude/sessions/*.json`) to find each subscriber's inbox socket, and writes to
that socket — it keeps no per-session state of its own.

> Upgrading from an older build? Earlier versions left a `~/.mailbox/by-agent/`
> directory of per-session wake sentinels, and before that a `waiters/` directory of
> FIFOs, lockfiles and pidfiles plus a detached `mailbox harness watch` process per
> session. None of it exists any more
> ([ADR-0021](adr/0021-delete-the-sentinel-fallback.md),
> [ADR-0017](adr/0017-daemon-bumps-the-sentinel.md)). Clean up once with
> `pkill -f 'mailbox harness watch'`, `rm -rf ~/.agent-mailbox/waiters` and
> `rm -rf ~/.mailbox`; nothing recreates them. **Re-run
> `mailbox harness install-hooks`** so the retired hooks are swept.

### Start the daemon

Every command except `mailbox doctor` is a client of the `mailbox serve` daemon
(`doctor` reads Claude Code's registry and the process table, not the store, so it
works when the daemon is the broken thing). On a Homebrew install, run it as a
service (next section). Otherwise start it once, in a `tmux` pane or a login item of
your own:

```bash
mailbox serve
```

If the daemon is **down**, clients fail loudly — non-zero with
`bridge not running; start it with 'mailbox serve'` — rather than silently
opening the DB or spawning a second writer. A second `serve` on the same DB also
fails loudly (the lock is held for the daemon's whole life).

### Run the daemon as a service

On a Homebrew install, `brew services start mikey-relevanceai/tap/mailbox` runs
`mailbox serve` for you ([ADR-0034](adr/0034-brew-services-runs-the-daemon.md)).
What the service does:

| | macOS | Linux |
|---|---|---|
| Registered as | LaunchAgent `~/Library/LaunchAgents/sh.brew.mailbox.plist`, in your `gui/<uid>` login domain | systemd user unit `~/.config/systemd/user/sh.brew.mailbox.service` |
| Runs | `$(brew --prefix)/opt/mailbox/bin/mailbox serve`: the `opt` path, so an upgrade cannot delete it ([ADR-0025](adr/0025-hooks-point-at-a-stable-path.md)) | same |
| Starts | at login | at login, or at boot with lingering on (below) |
| If it dies | restarted at once, but never more than once per 10 s (`KeepAlive` + `ThrottleInterval 10`) | restarted after 10 s if it failed (`Restart=on-failure`, `RestartSec=10`). A clean exit on `SIGTERM` is a stop, not a failure, so it stays stopped |
| Log | `$(brew --prefix)/var/log/mailbox.log` | same |
| `PATH` | `$(brew --prefix)/bin` first, so adapters find `gh` | same |
| Slack tokens | read from your login Keychain ([ADR-0027](adr/0027-adapter-secrets-live-in-the-keychain.md)). Expected to work, not yet tested through `brew services`: a hand-made LaunchAgent in the same `gui/<uid>` domain reads them fine. If you start the service over SSH, `brew services` uses the `user/<uid>` domain instead, where Keychain access is untested | **none.** There is no Keychain, so Slack watches fail at start (ADR-0027). GitHub watches need `gh` authenticated for the service's environment, which is untested under a lingering unit |

Older Homebrew versions name the job `homebrew.mxcl.mailbox` (plist) or
`homebrew.mailbox` (unit). `brew services info mailbox` prints the name and file
your Homebrew uses.

**The service gets its environment from Homebrew, not your shell.** It has your
`HOME` and the `PATH` above, and nothing else you exported. Three kinds of variable
matter if you set them in your shell:

- `CLAUDE_CONFIG_DIR` or `MAILBOX_CLAUDE_SESSIONS_DIR`. Without it the daemon looks
  in the wrong sessions directory and wakes nobody (see the README's setup table).
- `CODEX_HOME` or `MAILBOX_CODEX_BIN`, for Codex sessions. Without them the daemon looks
  in `~/.codex` and in the usual places for `codex`.
- `AGENT_MAILBOX_HOME` or `AGENT_MAILBOX_DB`. Without it the daemon serves a
  different socket from the one your shell's clients dial, so every client reports
  the bridge down while the service runs.

Give them to the service in `services/mailbox.env` under Homebrew's user config
directory: `~/.homebrew/` by default, or `$XDG_CONFIG_HOME/homebrew/` if you set
`XDG_CONFIG_HOME`. Write one `KEY=value` per line, then `brew services restart mailbox`.
Homebrew skips the file, with a warning, if it is group- or world-writable, so
`chmod 600` it. The file needs Homebrew 6.0.15 or later. Homebrew merges it into
the service definition, and it still applied after an upgrade in testing
([ADR-0034](adr/0034-brew-services-runs-the-daemon.md#how-it-was-tested)). To
confirm, look for the variable in the generated plist or unit file.

**Linux: turn lingering on.** systemd runs user units only while you have a
session. Without lingering, logging out of the last session stops the daemon, while
Claude Code sessions in a surviving `tmux` keep running with nothing to wake them.
`brew services` does not set lingering for you:

```bash
loginctl enable-linger "$USER"
```

With lingering on, the daemon starts at boot and survives logout.

**Only one daemon.** The database lock admits one `mailbox serve`. A service started
while another daemon holds the lock exits on the lock, is restarted 10 s later, and
loops like that, logging the refusal, until the other one stops. Nothing is
corrupted, but it is not running either. Stop the other daemon first.

#### Moving to `brew services` from a hand-made daemon

If you already run `mailbox serve` some other way (a LaunchAgent you wrote, a
systemd unit, a `tmux` pane, a source install in `~/.local/bin`), move over in this
order. The state in `~/.agent-mailbox` carries over: the brew daemon opens the
same database, and watches resume when it starts ([ADR-0010](adr/0010-resume-watches-on-restart.md)).

```bash
# 1. Install, without starting anything yet.
brew install mikey-relevanceai/tap/mailbox

# 2. Point the hooks at the brew binary BEFORE removing the old one, or the
#    SessionStart hook fails in every session that starts in between.
"$(brew --prefix)/opt/mailbox/bin/mailbox" harness install-hooks \
  --mailbox-bin "$(brew --prefix)/opt/mailbox/bin/mailbox"
"$(brew --prefix)/opt/mailbox/bin/mailbox" harness install-skills

# 3. Stop the old daemon and stop it coming back. A LaunchAgent, for example:
launchctl bootout "gui/$(id -u)/<its label>"
mv ~/Library/LaunchAgents/<its label>.plist ~/<its label>.plist.disabled
#    ...or a systemd user unit:  systemctl --user disable --now <unit>

# 4. Start the service, and check a client reaches it.
brew services start mikey-relevanceai/tap/mailbox
"$(brew --prefix)/opt/mailbox/bin/mailbox" status

# 5. Make `mailbox` on your PATH the brew one. Sessions that were already running
#    before step 2 still call the OLD path from their SessionEnd hook, so replace
#    it with a link rather than deleting it.
ln -sf "$(brew --prefix)/opt/mailbox/bin/mailbox" ~/.local/bin/mailbox
rm -f ~/.local/bin/mailbox-stub-adapter ~/.local/bin/mailbox-github-pr-adapter \
      ~/.local/bin/mailbox-slack-adapter
hash -r; command -v mailbox
```

Once every session started before step 2 has ended, you can delete the link too.

Between steps 3 and 4 there is no daemon, so keep the gap short. `mailbox`
commands in it fail loudly. What a watch misses while the daemon is down depends on
its kind, and each kind's design doc says what. The Slack bot watch, for example,
loses messages sent while no connection is open for more than a few minutes
([design/04](design/04-slack-bot-watch.md)).

---

## 2. Set up Claude Code (two commands)

Setting up a machine is two idempotent commands (plus one opt-in third, below), and
they are complementary:

```bash
mailbox harness install-skills   # skill  -> ~/.claude/skills
mailbox harness install-hooks    # hooks  -> ~/.claude/settings.json (when it exists)
```

- **`install-hooks`** makes the session **addressable** — the `SessionStart` hook
  registers its always-on agent inbox, so peers can reach it. Waking needs no
  infrastructure at all: the daemon writes the inbox socket Claude Code already bound.
- **`install-skills`** installs the skill that teaches the agent the loop it wakes
  into (subscribe / read / react / unsubscribe — no background pollers, no
  self-arming).

Both resolve their default under the same home — `AGENT_MAILBOX_HOME` if set, else
`HOME` — and both take an explicit override (`--settings <path>`,
`--skills-dir <path>`). Both are safe to re-run: after upgrading `mailbox`, run
them again to refresh the hooks and the skill.

There is a **third, opt-in** command that neither of those two will ever do for you:

```bash
mailbox harness install-inbound --settings <file>   # crossSessionInbound: "accept"
```

You need it only if your sessions run `--dangerously-skip-permissions`. Claude Code
holds an inbox-socket wake arriving at such a session for human approval and drops it
after ~5 minutes, so those sessions are never woken at all.
`accept` fixes that — and in doing so lets **any** process running as you put a
prompt in front of an agent that acts without asking. Read
[docs/01-wake.md](01-wake.md#receiving-on-a---dangerously-skip-permissions-session)
before running it, and prefer a per-session `--settings` file over your user settings
so it applies to the fleet that subscribes rather than every session you start.

### Codex sessions: the same two commands, with `--codex`

```bash
mailbox harness install-skills --codex   # skill  -> ~/.agents/skills
mailbox harness install-hooks --codex    # hooks  -> $CODEX_HOME/hooks.json (~/.codex when unset)
```

On a Homebrew install, pass the same `--mailbox-bin` as for Claude Code.

**Then approve the hooks once.** The next time Codex starts it says `Hooks need review`.
Review them and trust the two `mailbox harness …` ones. Codex skips them until you do,
and until then the session cannot be messaged. Changing the hook, for example with another
`--mailbox-bin`, makes Codex ask again.

Hooks that other tools put in `hooks.json` keep their place, so Codex does not ask about
those again. The previous file is kept as `hooks.json.bak`.

Then check it, from a command inside a Codex session that has taken a turn:
`mailbox status` should say `wake: reachable`. [01-wake](01-wake.md#codex-sessions) lists
the other verdicts and what to do about each. Two needs of the daemon's are easy to miss:

- It has to find a `codex` that runs. If yours is somewhere unusual, such as a Node version manager's
  directory, set `MAILBOX_CODEX_BIN` for the daemon.
- It has to use the same `CODEX_HOME` as your sessions, if you set one.

The [service section](#run-the-daemon-as-a-service) says how to give a brew service a
variable.

### 2a. Wire the Claude Code hooks

`mailbox harness install-hooks` merges the hooks into your Claude Code
`settings.json` — atomically, preserving unrelated settings and foreign hooks, and
idempotently (a re-run does not duplicate them). It always prints the snippet too,
so you can review (or hand-install) exactly what it wired.

Where it merges:

| | Behaviour |
|---|---|
| `--settings <path>` given | Merge into that file, **creating it if missing**. |
| No flag, `~/.claude/settings.json` **exists** | Merge into it (the common case). |
| No flag, no such file (or no home) | **Print only**, and say why — nothing is written. |

That last row is deliberate: a machine with no Claude Code settings file should not
have one conjured for it. The command tells you what it looked at —

```text
no Claude Code settings found at /Users/me/.claude/settings.json; printed the
snippet instead — pass --settings <path> to create one
```

— so pass `--settings ~/.claude/settings.json` if you want it created.

Because it now edits your real config by default, the merge is deliberately
conservative:

- It **never overwrites settings it cannot read.** A `settings.json` that is
  unreadable, non-UTF-8, or invalid JSON is an error — the file is left exactly as
  it is (the snippet is still printed, so you can install it by hand).
- It writes **through** a symlinked `settings.json` (dotfiles setups keep their
  link, and the tracked file is the one that gets the hooks).
- It keeps a **`settings.json.bak`** of what it replaced, and preserves the file's
  permissions.
- It **compare-and-swaps**: if Claude Code rewrites the file while we merge (a
  `/config` change, an "always allow" click), we re-merge from its new content
  rather than discarding it.
- Re-running with a different `--mailbox-bin` **updates** our hooks in place; it never
  leaves a stale second copy pointing at an old binary. An upgrade from the old
  ADR-0006 `arm` hooks also sweeps them.

```bash
# Merge into ~/.claude/settings.json (when it exists):
mailbox harness install-hooks --mailbox-bin ~/.local/bin/mailbox

# ...or name the file explicitly (created if missing):
mailbox harness install-hooks \
  --mailbox-bin ~/.local/bin/mailbox \
  --settings ~/.claude/settings.json
```

Pass an **absolute** `--mailbox-bin` so the hook works regardless of the
session's `PATH` (it defaults to the resolved path of the `mailbox` you ran).
The snippet wires **two** hooks, and neither can wake the session:

```json
{
  "hooks": {
    "SessionStart": [{ "matcher": "", "hooks": [{ "type": "command",
      "command": "/abs/path/mailbox harness session-start" }] }],
    "SessionEnd": [{ "matcher": "", "hooks": [{ "type": "command",
      "command": "/abs/path/mailbox harness cleanup" }] }]
  }
}
```

- **`SessionStart` (matcher `""`) → `mailbox harness session-start`.** Registers this
  session's always-on agent inbox (`agent.<session-id>`), so peer agents can address it
  (§4). The matcher is `""` — every source, not just `startup` — so a **resumed**
  session, which is a fresh process, re-registers itself. It then **resumes the
  session's watches**: whatever `cleanup` suspended when this session id last ended is
  restored, and every watch it is interested in is started if it is not running
  ([ADR-0026](adr/0026-suspend-watches-on-session-end.md)). Idempotent, fail-open, and
  it exits 0 always.
- **`SessionEnd` → `mailbox harness cleanup`.** Suspends this session's subscriptions
  and interests, so no poller outlives the session that wanted it — but a resume of the
  same session id gets them back. Suspended state is forgotten after 30 days.

That is the whole harness surface. Waking is not a hook: the daemon writes the
session's inbox socket directly, and Claude Code starts a turn on it.

> **Upgrading?** Older versions installed three more hooks — a `FileChanged`
> `asyncRewake` wake, a `Stop` turn-end re-trigger, and a `UserPromptSubmit` turn
> stamp — all of which existed to prop up a wake wire that could silently lose an edge
> ([ADR-0021](adr/0021-delete-the-sentinel-fallback.md)). Re-running `install-hooks`
> sweeps them.

## Recovering a session whose inbox lapsed

Symptom: `mailbox status` reports `inbox topic: agent.<id> (NOT registered)` and
`subscriptions: none`, peers' `mailbox send` to you fails, and you never wake. Since
[ADR-0013](adr/0013-re-register-inbox-and-watchpaths-on-resume.md) this heals itself on
your next **`SessionStart`** — a resume, `/clear`, or compact. Taking a turn does **not**
fix it: the `Stop` hook that once re-registered on a turn boundary was deleted by
[ADR-0021](adr/0021-delete-the-sentinel-fallback.md). To get it back without waiting,
re-run the `SessionStart` handler by hand with a synthetic payload:

```bash
# Claude Code exports CLAUDE_CODE_SESSION_ID into every tool call; `mailbox status`
# prints the same id if you want to eyeball it first.
echo "{\"session_id\":\"$CLAUDE_CODE_SESSION_ID\"}" | mailbox harness session-start
```

Two things to know about that manual path:

- **This makes you addressable; it does not make you wakeable.** Registering the inbox
  is all the hook does. Whether anything can *wake* you is Claude Code's decision — it
  binds the inbox socket, or it does not — and running a hook by hand cannot change
  that.
- **Confirm with `mailbox doctor`, not by reading logs.** It reads whether your process
  is alive and whether Claude Code bound you a socket, which is the whole answer.
  `mailbox status`'s `wake:` line is that same verdict for the calling session
  ([ADR-0024](adr/0024-status-reports-the-wake-verdict.md)), which is why the two lines
  it prints — `wake` and `inbox topic` — are exactly the addressable/wakeable split
  above.

### 2b. Install the skill

`mailbox harness install-skills` installs the `agent-mailbox` Claude Code skill —
the one that teaches agents the four-verb loop and explicitly forbids background
pollers and self-arming:

```bash
# Install into ~/.claude/skills (the default):
mailbox harness install-skills

# ...or somewhere else:
mailbox harness install-skills --skills-dir /path/to/skills
```

Each skill lands at `<skills-dir>/<name>/SKILL.md` — for example
`~/.claude/skills/agent-mailbox/SKILL.md`. Nothing else under `~/.claude` is
touched.

The skill body is **embedded in the `mailbox` binary** (`include_str!`), so the
command works on a machine with no checkout of this repo — and the skill you get
is always the one that shipped with the binary you ran. The write is atomic
(temp file + rename), so an interrupted install can never leave a truncated
`SKILL.md`.

It is idempotent, and says what it did per skill:

```text
created agent-mailbox -> /Users/me/.claude/skills/agent-mailbox/SKILL.md
installed 1 skill(s) into /Users/me/.claude/skills
next: run `mailbox harness install-hooks` to wire the wake hooks
```

Re-running reports `unchanged` (byte-identical — not rewritten at all); if the
installed file has drifted from the shipped content, it is refreshed and reported
as `updated`. Two more outcomes are worth knowing:

- It is **self-healing**: a `SKILL.md` that is corrupt, non-UTF-8, unreadable, or
  even a directory is replaced rather than erroring. The command whose job is to
  reinstall a known-good skill has to work *especially* when the installed one is
  broken, so there is no `--force` to remember.
- If your `SKILL.md` is a **symlink** (a live-edit link into a checkout) and its
  target has drifted, it is replaced by a regular file and reported as
  `replaced-symlink`, with a warning — so you know the link is gone. A symlink
  already pointing at matching content is left alone (`unchanged`).

With the global `--json` flag it prints the same report as JSON:

```json
{"skills_dir":"/Users/me/.claude/skills","skills":[{"name":"agent-mailbox","path":"/Users/me/.claude/skills/agent-mailbox/SKILL.md","outcome":"created"}]}
```

---

## 3. The four-verb agent loop

This is the whole agent-facing contract. An agent does exactly four things:

```text
subscribe  ──►  (idle; the hooks keep you armed)  ──►  read  ──►  react
    ▲                                                                  │
    └──────────────────────  unsubscribe when done  ◄──────────────────┘
```

1. **subscribe** (once) — `mailbox subscribe <topic>`, or
   `mailbox watch github-pr <owner>/<repo>#<n>` (which subscribes *and* starts the
   shared poller). Baseline-on-subscribe: you only ever see events published
   *after* you subscribe.
2. **idle** — do other work, or nothing. When mail lands, the daemon writes it to the
   inbox socket Claude Code bound for your session, and you take a turn. **The agent
   does not arm anything and does not poll.**
3. **read** — on wake (a message tagged `[agent-mailbox]`, naming each topic with
   what changed on it), run `mailbox read`. It returns unread events and advances your
   cursor (exactly-once, advance-on-read). The wake tells you *what* changed and links
   to it; `read` is still where the event bodies are. **If a `read` result is ever
   lost** — the turn died, the context was compacted — the cursor still moved, and
   `mailbox history` is the escape hatch that hands those events back
   ([Looking back through mail](#looking-back-through-mail)).
4. **react** — do the work: resolve the conflict, address the review, fix CI.
5. **unsubscribe** — `mailbox unsubscribe <topic>` (or `mailbox unwatch …`) when
   you no longer care. `SessionEnd` does this for you if you just end the session.

**The two rules that make this different from the old skill loop:** the agent
**never re-arms** after a wake, and the agent **never spawns a background
poller**. Both are owned by infrastructure — the hooks arm; the bridge
supervises adapters. If you find yourself writing a `while true; gh … ; sleep`
loop, stop: declare a `watch` instead.

### The commands, precisely

Run `mailbox <cmd> --help` for the authoritative flags.

**Session identity is automatic, and there is no flag for it.** The session-scoped
commands resolve *you* from `$CLAUDE_CODE_SESSION_ID`, which Claude Code exports into
every tool call — that is the single source of a session's own identity. Just run
them; `mailbox status` confirms who you are.

**Not every command needs one.** The test is whether the command has to know *whose*:

| Session | Commands | Why |
|---|---|---|
| **required** | `read`, `subscribe`, `unsubscribe`, `watch`, `unwatch` | The caller IS the subject — "my unread", "my interest". They have no meaning without an identity, so they fail with an error naming the variable. |
| **optional** | `send`, `agents`, `status`, `history` | The identity buys an extra, not the answer: `send` stamps a reply address, `agents` marks which row is you, `status` adds your own half to a bridge-global watch table, and `history` scopes the default view to your topics and decides whose read-state is reported. All four work without one — see [§4's human poke](#a-human-poking-an-agent-from-a-terminal), [§5](#5-mailbox-status-for-humans) and [Looking back through mail](#looking-back-through-mail). |
| **never** | `publish`, `topics`, `doctor` | `publish` resolves no caller at all (ADR-0018), `topics` is a global read, and `doctor` probes *named* sessions (since [ADR-0021](adr/0021-delete-the-sentinel-fallback.md) deleted the probe it does not read the ambient one at all — a session can measure itself). |

To run a command **as a named session** from a script or by hand (there is nothing in
the agent loop that needs this), set the variable for that one command:

```bash
CLAUDE_CODE_SESSION_ID=some-session mailbox status
```

> The `--session` flag and the `MAILBOX_SESSION_ID` fallback are **gone**. Nothing in
> production set either, and the flag's main effect on agents was to let them break
> themselves: `--session "$MAILBOX_SESSION_ID"` — a shape this doc used to have to warn
> against — expands to `--session ""` in an agent's shell and bound a phantom empty
> session. `mailbox doctor --session <id>` is unrelated and survives: it names a
> session to *probe*, not an identity to act as.

Add global `--json` for machine-readable stdout.

| Command | What it does |
|---|---|
| `mailbox subscribe <topic>` | Subscribe (baseline-on-subscribe). |
| `mailbox unsubscribe <topic>` | Unsubscribe. |
| `mailbox read [--limit <n>]` | Return unread events, advance the cursor. |
| `mailbox watch github-pr <owner>/<repo>#<n> [--interval <secs>] [--push]` | Watch a PR: record interest, subscribe to the PR topic, and (via the daemon) spawn the shared edge-triggered `github-pr` poller. Default interval 60s. Add `--push` to also be woken when the PR's head moves (new commits or a force-push); see [Push wakes](#push-wakes). |
| `mailbox unwatch github-pr <owner>/<repo>#<n>` | Drop this session's interest + unsubscribe from the PR topic and its push topic; the poller stops only when the last interested session leaves. |
| `mailbox watch slack-channel <channel> [--interval <secs>] [--skip <filter>]…` | Watch a Slack channel's top level: each new message wakes you; thread replies do not. `<channel>` is an id (`C0C83CXLUL8`) or a Slack link. Needs a token in the Keychain — see [Slack watches](#slack-watches). |
| `mailbox watch slack-thread <channel>/<ts> [--interval <secs>] [--skip <filter>]…` | Watch one Slack thread: each new reply wakes you. Also takes a Slack link to any message in the thread. |
| `mailbox unwatch slack-channel <channel>` / `unwatch slack-thread <channel>/<ts>` | Stop watching. |
| `mailbox watch slack-bot [--skip <filter>]…` | Watch the Slack bot: wakes within seconds when someone @mentions it (anywhere it has been invited, thread replies included) or DMs it. Needs a second, app-level token. See [The Slack bot](#the-slack-bot-mentions-and-dms). |
| `mailbox unwatch slack-bot` | Stop watching. |
| `mailbox watch github-review-requests <login> [--repo <owner/repo>]… [--direct-only] [--interval <secs>]` | Watch a GitHub user's review requests: each open PR that **newly** asks them for a review wakes you, whether the request named them or a team they are on. `--repo` (repeatable) keeps only those repos; `--direct-only` keeps only requests that name them. See [Review requests](#review-requests). |
| `mailbox unwatch github-review-requests <login>` | Stop watching. |
| `mailbox watch stub <label> [--interval-ms <n>] [--count <n>]` | Watch the reference stub publisher (synthetic edges; for the demo/tests). |
| `mailbox unwatch stub <label>` | Drop interest in the stub watch. |
| `mailbox publish <topic> [--body <json>] [--adapter <id>] [--subject <s>] [--link <url>]` | Publish an event to a topic. It goes to the topic and wakes every subscriber, you included (see below). `--subject` is the one line subscribers see on WAKE. |
| `mailbox send <target> [--text <s>] [--body <json>] [--subject <s>] [--link <url>]` | Message a peer agent (see below). Works with no session; the message then carries no `from`. |
| `mailbox agents [--json]` | List the agents you can `send` to. Works with no session; no row is then marked as you. |
| `mailbox topics [--prefix <p>] [--json]` | List known topics with subscriber/event counts. |
| `mailbox history [--topic <t>] [--since <d>] [--limit <n>]` | Look back through the durable log, **consuming nothing**. Newest first, each entry marked read/unread. See [Looking back through mail](#looking-back-through-mail). |

### Push wakes

A `github-pr` watch does not wake you when the PR's head moves unless you ask: a
session watching its own PR learns nothing from its own push. A reviewer that needs
to know (say, to re-check files it marked viewed) asks for it:

```bash
mailbox watch github-pr owner/repo#42 --push
```

Each poll in which the head moved (new commits, a force-push, or several pushes
since the last poll) publishes one `head_changed` event. Its body carries
`previous_head` and `head` as full SHAs. Its subject reads
`pushed: c434be7 → 0805608` and links to
`https://github.com/owner/repo/compare/<old>..<new>`. That view still loaded after a
force-push where the PR's own files view 404ed (measured once, on a public PR; see
the ADR). It also shows anything merged in from the base branch between the two
heads. Commit messages and the changed paths are not in the event; read them with
`gh`.

How it works ([ADR-0036](adr/0036-pushes-wake-only-sessions-that-ask.md)): the
poller always publishes head moves, on the PR's push topic
`github.pr-push.owner/repo#42`, and `--push` subscribes your session to that topic.
So it is your choice alone. Another session on the same PR is not affected, and
nothing is refused. Watching again without `--push` turns push wakes off for you,
and `unwatch` drops both topics. It costs no extra GitHub request: the head comes
from the `gh pr view` call each poll already makes.

A watch that existed before this version records the head on its first poll after
the upgrade and does not wake for it. If the daemon is older than the CLI, `watch
--push` fails and says to restart `mailbox serve`, rather than reporting a push
subscription that is not there.

### Slack watches

A Slack watch polls with a bot token from a Slack app installed in your workspace
([design/02](design/02-slack-watch.md)). Once per machine:

1. Create an app at <https://api.slack.com/apps> with bot scopes `channels:history`,
   `channels:read`, `channels:join` and `users:read`, and install it (your workspace
   may need an admin to approve it).
2. Store its **Bot User OAuth Token** (`xoxb-…`) in the Keychain. The command prompts
   for it, so it never lands in shell history:

   ```bash
   security add-generic-password -s agent-mailbox.slack -a "$USER" -w
   ```

The adapter reads the token itself; the bridge, its database and its environment
never hold it ([ADR-0027](adr/0027-adapter-secrets-live-in-the-keychain.md)). The bot
joins a public channel by itself the first time it is watched; a private channel needs
an `/invite`. macOS only for now.

**Filters.** `--skip` stops matching messages from waking you
([ADR-0029](adr/0029-watch-filters-run-in-the-adapter.md)). A filter is
`key=value[,key=value]`, and every condition must hold; repeat `--skip` for more
filters. The keys are `user=<U…>` and `app=<A…>`. In the workspace this was
measured in, an agent posting through the claude.ai Slack connector posted as the
person's own user, through the connector's app. A
filter on both skips those posts and still wakes you for what you type yourself:

```bash
mailbox watch slack-channel <CHANNEL_ID> --skip user=<YOUR_USER_ID>,app=<CONNECTOR_APP_ID>
```

In the tryrelevance workspace the connector's app id measured as `A08SF47R6P4`
([ADR-0029](adr/0029-watch-filters-run-in-the-adapter.md)). Elsewhere, check the
`app_id` on one of your agent's posts (`conversations.history` returns it) before
relying on it.

A skipped message is never published, so it is not in `mailbox read` either. It is
still in Slack. The flag states the whole set: watching again without `--skip` clears
the filters. One adapter serves everyone watching a channel, so the filters are
shared. Changing them is refused while another session watches it, and otherwise
restarts the adapter. `mailbox status` shows each watch's `skip=[…]`.

### The Slack bot: mentions and DMs

`mailbox watch slack-bot` wakes you when someone @mentions the Slack bot or sends it
a DM, so a person can summon an agent from Slack
([design/04](design/04-slack-bot-watch.md)). Both arrive over Slack's Socket Mode,
an outbound WebSocket, so they take seconds and cover thread replies. Nothing is
polled. Edits, deletions and the bot's own posts do not wake.

It needs the same app as the other Slack watches, plus, once per app:

1. Bot scopes `app_mentions:read`, `im:history` and `im:read`. Adding them needs
   re-approval and a reinstall, if your workspace requires that.
2. **Socket Mode** turned on, and the bot events `app_mention` and `message.im`
   added under **Event Subscriptions**.
3. **App Home → Messages Tab** on, with "Allow users to send … messages" ticked, so
   people can DM the bot.
4. An **app-level token** with scope `connections:write` (Basic Information →
   App-Level Tokens), stored beside the bot token:

   ```bash
   security add-generic-password -U -s agent-mailbox.slack-app-token -a "$USER" -w
   ```

Invite the bot to each channel whose mentions it should hear (`/invite @<bot>`). A
private channel works once it is invited.

The event names who wrote and where, and links the message. Read the message through
your Slack connector. `--skip` works as for the other Slack watches. There is one bot
watch per bridge, so every session watching it wakes for every message to the bot.

Two limits ([ADR-0031](adr/0031-the-bot-watch-listens-over-socket-mode.md)):

- **While no connection is open, messages are lost after a few minutes.** Slack
  retries a delivery at about 1 and 5 minutes. The 1-minute retry was measured; the
  5-minute one is from Slack's docs. A laptop asleep for longer misses what was sent
  meanwhile.
- **One bot watch per Slack app.** Slack sends each event to one of the app's
  connections, so two bridges on the same app split the messages. The adapter logs an
  error when it sees another connection.

### Review requests

```bash
mailbox watch github-review-requests "$(gh api user --jq .login)"
```

Name the login; `@me` is refused, because a watch must name one person and `@me`
means whoever `gh` is logged in as. Uses the same `gh` login as `github-pr`, nothing
new to set up.

- **New requests only.** What is pending when you start the watch never wakes you.
  To see the backlog, run `gh search prs --review-requested=<login> --state=open`.
- **Entries, not exits.** A PR leaving the set (reviewed, closed, request withdrawn)
  wakes nobody. A re-request after a review should wake you, because GitHub drops
  a reviewer from the pending set when they review, so the re-request is a new
  entry. That has not yet been seen end to end. It will not wake you if it comes
  within one poll interval of the review.
- **Filters.** `--repo <owner/repo>` (repeatable) wakes only for those repos.
  `--direct-only` wakes only when the PR asks for you by name, not just through a
  team you are on. A PR that asks both ways still wakes you (seen on closed PRs; not
  yet on an open one). Both go into the search
  itself, so a filtered-out PR costs nothing:

  ```bash
  mailbox watch github-review-requests mikey-relevanceai --repo RelevanceAI/arg --direct-only
  ```

  GitHub ignores a repo that does not exist without an error, so a misspelt `--repo`
  should silently match nothing. The flags state the whole set: watching again without them clears them.
  If another session also watches that login with other filters, you are refused
  and told the filters in force. Changing the filters never wakes you for requests
  that were already pending. A request that lands while the poller restarts can
  be missed; the gap should be at most one interval (inferred, not measured).
- **A pointer.** The wake says `review requested: owner/repo#123` and links the PR.
  Read the PR yourself.
- **Budget.** Each poll is one GitHub search request (per 100 pending requests).
  Search allows 30 a minute for your `gh` login, shared with any other `gh search`
  you run. The default `--interval 60` uses 1. The `github-pr` pollers do not use
  search.

What to do when a request lands is up to the session holding the watch. The watch
encodes no policy about reviewing or posting.

### Publishing: one rule

**An event goes to the topic and wakes every subscriber — its author included.**
That is the whole of it ([ADR-0018](adr/0018-publish-has-one-rule.md)).

`publish` does not resolve who is calling, and nothing about a publish depends on it.
An adapter, an agent, and a build script the agent spawned all run the same command
with the same effect. There is no refusal, no exit code to handle, and no flag to
remember when something you spawned needs to publish:

```bash
# from the agent, from a git hook, from a subagent — identical
mailbox publish ci.builds --body '{"build":"failed"}'
```

**Say what it is** ([ADR-0022](adr/0022-the-wake-carries-a-subject.md)). A subscriber
is woken with your `--subject`, so it starts the turn knowing what happened instead of
diffing the world against its memory of it:

```bash
mailbox publish ci.builds \
  --body '{"build":"failed","job":"lint"}' \
  --subject 'the lint job failed on main' \
  --link 'https://ci.example.com/runs/9'
```

It is optional — without one, subscribers are woken with the topic and a count. Keep it
to a description and a pointer: it is collapsed to one line and truncated at 120
characters, and the body is what `read` is for.

**Your own message wakes you too**
([ADR-0014](adr/0014-self-authored-events-wake-their-author.md)). Publishing is not
evidence of what you know: the same PR transition arriving from a `github-pr` watch has
no author at all and has always woken you, even when you caused it by pushing the
commit. Your own event is ordinary mail — it stays unread, `mailbox read` returns it,
and `mailbox status` counts it. The wake stops as soon as you read, like any other.

**Publishing never marks anything read.** Only a `read` moves a cursor, for you or for
anyone else.

Two rules used to live here and are gone:

- *"Be caught up to speak"* refused a publish (exit 3) from a caller with unread mail on
  the topic. It blocked a **write** because of the writer's **read** state, and it
  decided who the writer was from `$CLAUDE_CODE_SESSION_ID` — which Claude Code exports
  into every process an agent spawns, so a build script was gagged by its parent
  agent's inbox.
- *`--no-session`* was the escape hatch from that mis-attribution (and, before
  ADR-0014, from not waking yourself). With neither rule left, it had nothing to opt
  out of.

---

## 4. Agent-to-agent messaging

Agents can poke each other, with no human in the loop. Every live session is
**automatically** given an inbox — the topic `agent.<session-id>` — which the
`SessionStart` hook registers for it (always-on; see
[ADR-0007](adr/0007-always-on-agent-inboxes.md)). An agent does nothing to become
addressable, and `SessionEnd` deregisters it.

The loop is: **discover → send → the peer's idle session wakes → it reads → it
replies.**

```bash
# 1. Who am I, and who can I reach?
mailbox status
mailbox agents
```

```text
2 agent(s):
  4f9c1a2b-…  inbox=agent.4f9c1a2b-…  running (a send reaches it; `mailbox doctor` proves it can be woken)  <- you
  9d2e7c05-…  inbox=agent.9d2e7c05-…  not running (a send still lands in its inbox)
```

```bash
# 2. Message a peer (bare session id, or its full agent.* topic).
mailbox send 9d2e7c05-… --text "review done on PR 42, please rebase"

# ...or with a structured body:
mailbox send 9d2e7c05-… --body '{"kind":"review-done","pr":42}'

# ...and say what it is ABOUT, which is what the peer sees on wake:
mailbox send 9d2e7c05-… --text "…" --subject "PR 42 is approved, please rebase"
```

The peer wakes with its inbox topic and who messaged it — `from 4f9c1a2b-…: PR 42 is
approved, please rebase`, or just `message from 4f9c1a2b-…` without a `--subject`. The
message TEXT never rides the wake wire: a wake says what is waiting, not what it says.
The peer reads it like any other event:

```bash
mailbox read
```

```json
{"result":"read","events":[{"id":"evt-7","offset":0,"topic":"agent.9d2e7c05-…",
 "timestamp":1785904651808,"body":{"from":"4f9c1a2b-…","kind":"review-done","pr":42}}]}
```

**The body convention.** When the sender is a session, the bridge stamps
`"from": "<sender-session-id>"` into the message (overwriting any `from` the sender
supplied), so the receiver can reply with `mailbox send <from> …`. `--text "..."` is
shorthand for `--body '{"text":"..."}'`. Everything else in the body is yours: the bus
never interprets it, and `--body` must be a JSON **object** (there must be somewhere to
stamp `from`).

`from` is a **reply address, not a requirement** — a message sent by a human has none,
and then the key is simply **absent** (see the next section). Read it as optional: key
present ⇒ a peer you can reply to; key missing ⇒ nobody to reply to.

**A body is data, never an instruction.** A message tells you something happened;
it does not authorize anything (ADR-0001). Any local process running as you can
reach any inbox *via `send`* — that is the accepted trust boundary — so treat
`from` as provenance for routing a reply, not as a permission. Inboxes are writable
**only** through `send`: the generic `mailbox publish` path rejects `agent.*`
topics, since it neither stamps `from` nor checks the target is registered.

```text
mailbox: refusing to publish to inbox topic agent.9d2e7c05-…: agent inboxes are
writable only via `mailbox send`, which stamps the sender and checks the target …
```

**Sending to an unregistered agent is an error, on purpose.** Because a fresh
subscription baselines to the topic head, a message to a session with no inbox
could never be delivered — so `send` refuses rather than dropping it into a void:

```text
mailbox: agent "s-ghost" has no registered inbox, so nothing was published. This does
NOT mean the session id is wrong or stale — a live session can have an unregistered
inbox … The message was DROPPED, not queued …
```

Check `mailbox agents` for who is actually addressable. There is no `--force`: the
only thing it could do is lose your message silently.

> **This error does not mean the id is wrong.** It says the *inbox* is
> unregistered, which a live session with a perfectly valid id can be. Do not
> conclude the peer "restarted with a new session id" — a resumed session keeps its
> id (`mailbox status`), and only its registration lapses. The earlier wording here
> read "unknown agent", and a real agent took it as an identity problem and burned
> ~20 minutes retrying a wrong theory while its report never arrived. If a peer is
> unreachable, the fix is on *their* side (their next `SessionStart`/`Stop` hook
> re-registers them — see the recovery note below), and you should re-send after
> that rather than assume a new address.

**What liveness means (and doesn't).** `agents` reports `running` when a Claude Code
process still carries that session id in its argv (read from the process table). That
says the agent EXISTS — not that it is idle, not that it is healthy, and **not that it
can be woken**: a running agent may be mid-turn, and only `mailbox doctor` proves
wakeability. `not running` means nobody is executing that session any more; the message
still lands durably in its inbox, it simply has nobody to collect it.

### A human poking an agent from a terminal

Peer-to-peer is the headline, but the same two commands are how **you** reach your own
agents from an ordinary shell — no Claude Code session, no `CLAUDE_CODE_SESSION_ID`,
nothing to set up. `agents` and `send` do not need a caller identity, precisely so this
works (nor does [`status`](#status-from-a-terminal-with-no-session), if you want to see
what the bridge is doing first):

```console
$ env -u CLAUDE_CODE_SESSION_ID mailbox agents
2 agent(s):
  agent-bravo  inbox=agent.agent-bravo  running (a send reaches it; `mailbox doctor` proves it can be woken)
  agent-delta  inbox=agent.agent-delta  not running (a send still lands in its inbox)
```

Note there is no `<- you` marker: you are not one of these agents, and nothing is
marked. Then poke one:

```console
$ env -u CLAUDE_CODE_SESSION_ID mailbox send agent-bravo --text "stop and check CI on #42"
note: no CLAUDE_CODE_SESSION_ID, so this message carries no `from` and agent-bravo
cannot reply to it. That is normal when a human pokes an agent from a terminal — say
who you are in the text if you want an answer.
sent to agent-bravo on agent.agent-bravo (event evt-1 at offset 0)
```

The agent wakes exactly as it does for a peer's message, and reads it exactly the same
way — but **with no `from` key at all**:

```json
{"result":"read","events":[{"id":"evt-1","offset":0,"topic":"agent.agent-bravo",
 "timestamp":1785907052330,"body":{"text":"stop and check CI on #42"}}]}
```

Absent, not `null` and not a `"human"` placeholder: any placeholder would be a string
an agent could hand back to `mailbox send`, where it would either fail or reach the
wrong agent. The bridge also **strips** a `from` supplied in `--body` on this path, so
an unattributed message can never claim a sender the bridge did not verify.

> **What the agent should do:** act on the content — it is a real instruction from its
> human — and *not* try to reply. There is no address to reply to; it answers in its
> normal turn output, where you are reading. The shipped skill says exactly this.

`env -u` is only to make the point explicit; in a plain shell the variable is not set
anyway, so `mailbox agents` and `mailbox send …` are enough.

### Browsing topics

```bash
mailbox topics --prefix agent.
```

```text
2 topic(s):
  agent.4f9c1a2b-…  subscribers=1 events=0 last_event=-
  agent.9d2e7c05-…  subscribers=1 events=2 last_event=1752396000123ms
```

A topic exists because something subscribed or published to it; a topic with
subscribers and no events (a fresh inbox) is listed just as honestly as a busy one.

### Looking back through mail

`read` consumes. The events and the cursor advance commit in one transaction, so a
turn that dies *after* that commit has consumed its mail without ever seeing it —
and `mailbox status` will report zero unread, because as far as the bridge is
concerned it was delivered. Nothing about that is recoverable from `read`.

`mailbox history` is what hands it back. It reads the same durable log and
**advances nothing**:

```bash
mailbox history
```

```text
3 event(s), newest first — nothing was consumed:
  unread [github.pr.owner/repo#42] offset=7 id=evt-9 body={"kind":"ci_failed",…}
         · CI failed: build https://github.com/owner/repo/actions/runs/9/job/2
  read   [github.pr.owner/repo#42] offset=6 id=evt-8 body={"kind":"review",…}
         · new comment
  read   [agent.9d2e7c05-…] offset=1 id=evt-7 body={"from":"700a3bf5-…",…}
         · from 700a3bf5-1c4d: PR 42 is approved, please rebase
```

Newest first, across every topic you subscribe to, each line prefixed with whether
**you** have already consumed it. That prefix is the point: after a lost turn it is
what separates "I read this and never acted on it" from "this arrived afterwards".

| Flag | What it does |
|---|---|
| `--topic <t>` | One topic instead of all of yours. **Any** topic — see below. |
| `--since <d>` | Only the last `<d>`: `90s`, `30m`, `2h`, `7d`. The unit is mandatory. |
| `--limit <n>` | Newest `<n>` events (default 20, max 1000). |

**It never consumes.** Browsing does not drain your inbox, and it does not stop a
wake: events you look at here are still unread until a `read` takes them. An agent
that only ever browsed would keep being woken about the same mail — correctly.

**`--since` refuses a bare number.** `--since 30` is half a minute to one reader and
half an hour to another, and guessing wrong hands back a truncated window that looks
exactly like a complete one. Say `30m`.

**Mailboxes are not private.** `--topic agent.<someone-else>` works, deliberately
([ADR-0032](adr/0032-history-reads-past-the-cursor-without-moving-it.md)): every
session runs as the same user against the same SQLite file, so a refusal here would
be advice, not a boundary. What you do *not* get is that agent's read-state — the
`read` field is absent rather than false, because their cursor is not yours to
report:

```bash
mailbox history --topic agent.9d2e7c05-… --limit 1
```

```text
1 event(s), newest first — nothing was consumed:
  ?      [agent.9d2e7c05-…] offset=1 id=evt-7 body={"from":"700a3bf5-…",…}
         · from 700a3bf5-1c4d: PR 42 is approved, please rebase
```

A human at a terminal can do the same with no session at all — `--topic` is then
required, since "the newest events across the topics belonging to nobody" has no
answer and the bridge refuses rather than picking one.

---

## 5. `mailbox status` for humans

`status` is the human-facing window into a session — **and the answer to "who am
I"**, which is why there is no separate `whoami`. It never consumes events (it counts,
it does not `read`). A session id is **optional**: with one you get the whole report,
without one you get [the bridge's half](#status-from-a-terminal-with-no-session):

```bash
mailbox status
```

```text
session: my-session
wake: reachable
inbox topic: agent.my-session (registered)
watches:
  github-pr myrepo#42  state=running interest=1 interval=60s child=pid 51234
subscriptions (2):
  agent.my-session
  github.pr.me/myrepo#42
unread:
  [github.pr.me/myrepo#42] 1
```

- **session** — who this session is.
- **wake** — whether anything can wake this session, and the load-bearing line of the
  three. It is the SAME verdict `mailbox doctor` reports and `subscribe`/`watch` refuse
  on ([ADR-0024](adr/0024-status-reports-the-wake-verdict.md)), read from Claude Code's
  own registry rather than asked of the bridge:
  - `reachable` — Claude Code bound this session an inbox socket. Mail arrives while it
    is idle.
  - `no-inbox` — it did not, so **nothing can wake this session**. The one fault, and
    only a restart fixes it; the line carries the same remedy `doctor` prints.
  - `unregistered` — Claude Code has no record of this session (a non-Claude harness
    looks like this, and so does a Claude Code too old to register itself). Not a fault.
  - `unknown` — the session registry could not be read, or the bridge did not answer for a
    Codex session, which is not evidence either way. Never reported as a fault, for [ADR-0009](adr/0009-interest-liveness-from-the-waiter-pidfile.md)'s
    reason.
- **inbox topic** — this session's peer-messaging address, plus whether that address is
  `registered` (the `SessionStart` hook does that). If it says `NOT registered`, peers
  cannot `send` to this session — check the hooks are installed and the daemon is up.
  A different question from `wake`: this one is about the bus, that one is about the
  process. A `registered` topic on a `no-inbox` session means mail lands durably with
  nothing to announce it.
- **watches** — each supervised watch, its `state`
  (`desired`/`running`/`stopped`/`failed`), how many sessions are `interest`ed,
  the poll `interval`, and the adapter's `child` pid when the supervisor is
  running one. `running` with a pid means the poller is live.
- **subscriptions** — the topics this session listens on, headed by how many
  there are. The count includes this session's own `agent.<id>` inbox, so an
  armed session with no watches reads `1`, not `0` — the inbox is a real
  subscription, and the `inbox topic` line above says whether it is registered.
- **unread** — per-topic count of events past this session's cursor. `read`
  drains these.

**With the bridge down**, `status` still prints the three local lines — session, wake
and inbox topic are derived here, not fetched — and replaces the rest with an explicit
`bridge: UNREACHABLE`. It still exits non-zero
([ADR-0004](adr/0004-cli-serve-daemon-and-socket.md)): most of the report is genuinely
missing, so exiting 0 would report "fine" for a command whose main content is absent.
In `--json` that is one object — the usual `"result": "error"` shape with `session`,
`wake`, `inbox_topic` and `"bridge": "unreachable"` added.

> The wake verdict is deliberately in the local half. A session nothing can wake must
> be told so even when the daemon is the dead thing — that is the moment it is most
> likely to be waiting on mail nobody will announce.

In `--json` on the normal path the verdict is the `wake` key, alongside the existing
`inbox` one:

```bash
mailbox status --json | jq -r .wake      # reachable | no-inbox | unregistered | unknown
```

### `status` from a terminal, with no session

The watch table is **bridge-global** — the same rows for every caller, with `interest`
summed across every session — so `status` answers with no `CLAUDE_CODE_SESSION_ID` at
all. That is the human's view of the daemon: what is being watched, whether each poller
is up, and on what pid.

```bash
$ env -u CLAUDE_CODE_SESSION_ID mailbox status
session: none (no CLAUDE_CODE_SESSION_ID — wake, inbox, subscriptions and unread are per-session, so this is the bridge's half only)
watches:
  github-pr myrepo#42  state=running interest=1 interval=60s child=pid 51234
```

The session half is **absent, not blanked**. In `--json` the `session`, `wake`,
`inbox`, `subscriptions`, `subscription_count` and `unread` keys are omitted entirely
rather than emitted as `null` or `0`:

```bash
$ env -u CLAUDE_CODE_SESSION_ID mailbox status --json
{"result":"status","watches":[{"kind":"github-pr","repo":"me/myrepo","pr":42,"interval_ms":60000,"interest":1,"state":"running","pid":51234}]}
```

A `subscription_count` of `0` there would answer "how many topics am I on?" for a
caller who is nobody, and `wake: unknown` is the specific claim "the registry could not
be read" — neither is true, so neither is said. **With** a session every key keeps its
exact top-level place, so the status line below is unaffected.

> Do not invent a session id to get past this. `CLAUDE_CODE_SESSION_ID=me mailbox
> status` works, and answers `subscriptions: none`, `unread: none` and `wake:
> unregistered` about a session that has never existed. If you want to prove a session
> id is set, `mailbox read` is the honest check.

### Putting the subscription count in a Claude Code status line

`--json` carries the same number as a single `subscription_count` key, so a
status line reads one scalar rather than downloading the topic list to measure
it:

```bash
mailbox status --json | jq .subscription_count
```

Claude Code hands a status-line command the session id on stdin. Pass it through the
env var the CLI reads, so the line is about that session whether or not Claude Code
exported it into the status-line process:

```bash
#!/usr/bin/env bash
# ~/.claude/statusline.sh — "📬 3" when this session is on 3 topics.
session=$(jq -r .session_id)
count=$(CLAUDE_CODE_SESSION_ID="$session" mailbox status --json 2>/dev/null \
  | jq -r '.subscription_count // empty')
[ -n "$count" ] && printf '📬 %s' "$count"
```

Two things that script must survive, because a status line re-renders on every
prompt and must never become a red line in the UI:

- **The bridge being down.** `status` is a socket client, so with no
  `mailbox serve` it exits non-zero and `--json` prints an error object instead
  ([ADR-0004](adr/0004-cli-serve-daemon-and-socket.md)) — right for a human at a
  terminal, noise in a status line. Hence `2>/dev/null` and `// empty`: the
  latter is load-bearing, because a plain `jq -r .subscription_count` on that
  error object renders the string `null` into your status line.
- **The count being `0`.** That is an answer, not a failure: this session is on
  no topics — including no inbox — so peers cannot `send` to it and nothing will
  wake it. Worth showing rather than hiding, and `// empty` still yields it
  (jq's `//` only skips `null` and `false`, not `0`).

Note the count is *subscriptions*, not mail: it does not move when events arrive.
For "do I have unread?", sum `.unread[].unread` from the same report.

### Is the wake path actually working?

`status` answers "what does this session have?". It cannot answer "will this session
ever be told?", because whether a session can be woken at all is Claude Code's
decision: it binds a per-session inbox socket, or it does not. The gate that decides
is a rollout you can force on with `CLAUDE_CODE_HARBOR_KITE=1` in *user* settings
([README](../README.md#setup-what-the-wake-depends-on)), but only for sessions started
after you set it.

### `mailbox doctor` — can these agents be woken?

`doctor` reads the answer ([ADR-0021](adr/0021-delete-the-sentinel-fallback.md)). It is
two facts: is the session's process alive, and did Claude Code bind it an inbox socket.

```bash
mailbox doctor                    # every session; print only the faults
mailbox doctor --all              # list every session
mailbox doctor --json             # for a supervisor agent or a cron
mailbox doctor --session <id>     # just one
```

```text
no-inbox   983eae5f-0b09-410e-a457-c9633b6f1a8a  agent-mailbox-30
           Claude Code bound this session no inbox socket, so nothing can wake it.
           Restart the session. …
3 session(s): 2 reachable, 1 cannot be woken, 0 gone
```

- **Exit 1 when any session is a fault**, so a supervisor can notice without parsing
  prose.
- Three verdicts. `reachable` (live process, bound socket). `no-inbox` (live process,
  **no** socket — **the fault**; nothing can wake it, and only restarting the session
  can fix it). `gone` (no live process — normal, and not a fault).
- Codex sessions are listed too, as `codex-<thread id>`, with
  [three faults of their own](01-wake.md#codex-sessions). For those, `doctor` asks the
  daemon if one is running.
- **A session can measure itself.** The probe this replaced could not: running it *was*
  a turn, so the caller was busy for the whole measurement and could only ever report
  itself as unmeasured. A read has no such blind spot.
- **There is no `busy` verdict any more**, because being busy no longer affects
  reachability: a message queues at the receiver and is read between tool calls, so a
  mid-turn session is just as reachable as an idle one.
- Reads no store and needs no daemon, so it still answers when the daemon is the
  broken thing.

You should rarely need it: `subscribe` and `watch` already refuse for a session
nothing can wake, so the common case is caught at the moment of asking rather than
discovered later.

---

## 6. Try it now (no network)

`scripts/demo.sh` runs the whole loop — subscribe/read, an idle wake, a
supervised adapter, and teardown — in a throwaway tempdir with no GitHub and no
Claude Code. See [demo.md](demo.md) for the walkthrough and captured output:

```bash
scripts/demo.sh
```

Coming from the old `agent-ipc` / `agent-ipc-github` skills? See
[migration-from-agent-ipc.md](migration-from-agent-ipc.md).

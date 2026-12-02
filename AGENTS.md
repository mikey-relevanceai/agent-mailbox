# Repository guidelines for AI coding agents

Orientation for agents working in this repo. **Read [docs/00-index.md](docs/00-index.md) first** — it lists the design docs and when to use each.

## Keeping this file updated

When you change architecture, crate boundaries, commands, or agent-facing conventions, update this file and/or the relevant `docs/*.md` in the same change. Significant decisions also need an [ADR](docs/adr/README.md).

**Durable learnings live in the repo, not in an agent's private memory.** A root cause, a constraint, a gotcha, or a decision that a future agent (or teammate) would benefit from goes in the relevant `docs/*.md` or an ADR — where everyone can see it — not in per-agent memory that no one else can read. If you learn something worth keeping, write it down here or under `docs/`.

## What this is

Local durable **topic bus** for coding agents: adapters publish world-change events; the bridge stores them and writes each subscriber's wake to that session's Claude Code **inbox socket**, which makes an idle session take a turn. Agents react — they do not poll, and they do not arm anything.

```text
Adapters → publish → Bridge (topics + cursors + wake delivery) → inbox socket → Agent
```

Requires **Claude Code 2.1.226+**. A session Claude Code bound no inbox socket cannot be woken by anything — the gate is a rollout, forced on with `CLAUDE_CODE_HARBOR_KITE=1` in *user* settings, and read once at session start. `bypassPermissions` sessions also need `crossSessionInbound: "accept"`. Both are in [the README](README.md#setup-what-the-wake-depends-on).

## Working agreements (must follow)

Full detail: [docs/03-working-agreements.md](docs/03-working-agreements.md).

1. **Branch + PR by default.** Do not push commits to `main` unless the human explicitly asks for that in the current request.
2. **ADRs** for durable decisions under `docs/adr/`.
3. **Design docs** for major systems/subsystems under `docs/design/`.
4. **mikey-in-a-box** — install and follow those skills (install steps in the working-agreements doc).

## Hard boundaries

- **Adapters never import bridge internals.** They speak the protocol only (CLI / socket today; WASI later). Live under `adapters/`.
- **Protocol vs transport.** Wire/domain types live in `mailbox-protocol`. How an adapter is hosted (`SubprocessTransport` now, `WasiTransport` later) is a replaceable host boundary — do not leak transport into protocol or storage.
- **Pointer, not payload.** A wake carries topic names, unread counts, and each event's `subject` — one bounded, single-line description its publisher wrote, plus an optional link ([ADR-0022](docs/adr/0022-the-wake-carries-a-subject.md)). It carries **no body, ever**: bodies are read from the durable log. Wake is ingress, not authority. A subject NAMES the change and points at it (`new comment` + its permalink, `CI failed: build` + the failing run); it never quotes content. `Subject` is a parsed type for exactly this reason — the wake wire's shape must not depend on adapters behaving.
- **The wake rides Claude Code's cross-session envelope, and its text opens with `[agent-mailbox]`.** The content is wrapped in `<cross-session-message from-name="agent-mailbox">…</cross-session-message>` ([ADR-0033](docs/adr/0033-the-wake-rides-the-cross-session-envelope.md)): that tag is what makes the pane show a wake as one line (`› Message from @agent-mailbox: <first line> (ctrl+o to expand)`) instead of Claude Code's full peer wrapper. The tag is bridge-minted, so the first thing a publisher can influence is still after `[agent-mailbox]`. The prefix is how a woken agent knows which system started its turn, and therefore which skill to load. Nothing after it may forge another one, which is why a subject may not contain a newline, and why `peer::frame` breaks any envelope tag inside the body. The first line is the only one the pane shows, so it carries the news (`one new message from <source> — <subject>`, or a count). The envelope is undocumented Claude Code behaviour: after a Claude Code upgrade, check it still renders with `scripts/probe-wake-render.py`.
- **The wake path is one hop.** `publish` → the `serve` daemon looks the subscriber up in Claude Code's session registry (`~/.claude/sessions/*.json`) and writes its **inbox socket**; Claude Code starts a turn on an idle session ([ADR-0021](docs/adr/0021-delete-the-sentinel-fallback.md), [ADR-0020](docs/adr/0020-peer-inbox-socket-is-the-wake-wire.md)). There is **no sentinel, no `watchPaths`, no `FileChanged` hook, no exit-2 wire and nothing per-session on our side**. Do not reintroduce a hop between the daemon and the socket: the process that commits the event is the process that should deliver the wake.
- **Do not rebuild a fallback wake path.** One existed — a sentinel file plus a `FileChanged` hook — and it was deleted after being watched fail silently with everything configured correctly (ADR-0021 has the evidence). Every silent-deafness bug this project has had lived in it. If the socket is unavailable, the correct behaviour is to say so loudly, which is what `doctor` and the `subscribe`/`watch` refusal do.
- **Delivery IS the turn, so nothing may be sent idly.** There is no anti-loop between the socket and the model — no hook re-reads the store and exits 0 for you. Never deliver a wake for an empty unread set, and never put anything on that wire you would not spend a model turn on.
- **We claim no permission class.** The frame carries no `from-mode`, and no top-level `from` reply address either — the envelope's `from-name` is all we take from `SendMessage`'s format (ADR-0033). Claiming `bypass` is believed without verification and would reach a `bypassPermissions` receiver — but it is untrue, it makes the receiving agent believe a peer Claude session is speaking, and it is *also* what makes every permission-prompting receiver HOLD the message. The honest frame is the more deliverable one. A `bypassPermissions` fleet opts in with `mailbox harness install-inbound`; **`install-hooks` must never set `crossSessionInbound` implicitly.**
- **Tell an agent it cannot be woken while it can still hear you.** `subscribe` and `watch` refuse when Claude Code registered the calling session and gave it no socket. A warning on stderr in an unattended session is read by nobody, which is indistinguishable from the silent failure it replaces. Refuse only on unambiguous evidence: an unreadable registry, or a session Claude Code never registered, is not proof of anything.
- **Session liveness comes from the process table, never from a file — Claude Code's registry included.** A session's subscriptions and interests outlive the Claude Code process they belong to, and so does its `~/.claude/sessions/<pid>.json` entry (this machine had nineteen, spanning five days). The registry answers "where would I reach this session?", never "is it alive?" — treat a socket path from it as a delivery *address* whose existence is still worth checking, not as proof of anything. `doctor::live_claude_sessions` reads Claude Code's registry and confirms each entry against the process table; it is the ONE liveness signal, used by `mailbox agents`, the TTL sweep's interest refresh, and the supervisor's resume/retry ([ADR-0021](docs/adr/0021-delete-the-sentinel-fallback.md), over [ADR-0017](docs/adr/0017-daemon-bumps-the-sentinel.md) and [ADR-0009](docs/adr/0009-interest-liveness-from-the-waiter-pidfile.md)). Read it ONCE per operation.
- **Single-writer SQLite.** Only the `mailbox serve` daemon mutates the DB; other commands are Unix-socket clients ([ADR-0003](docs/adr/0003-single-writer-sqlite.md), [ADR-0004](docs/adr/0004-cli-serve-daemon-and-socket.md)). The daemon holds an exclusive `flock` (`<db-dir>/mailbox.lock`) for its whole life, so a second `serve` on the same DB fails loudly rather than becoming a second writer. The one read-only exception is `doctor`, and it opens no store at all any more — it reads Claude Code's registry and the process table ([ADR-0021](docs/adr/0021-delete-the-sentinel-fallback.md)), because a health check must work when the daemon is the broken thing. ADR-0004's original `wait` carve-out is void.
- **Bridge down fails loud.** Socket clients never auto-spawn the daemon and never open the DB directly; if `serve` is down they exit non-zero with "start it with `mailbox serve`" ([ADR-0004](docs/adr/0004-cli-serve-daemon-and-socket.md)).
- **Supervised adapters.** Long-running pollers are owned by the bridge (start/stop/idempotent, one per external entity, refcounted interest); agents must not leave naked background `gh` loops ([design/01](docs/design/01-mvp-github-watch.md)). Adapter *process* supervision is implemented (card 08): the `serve` daemon owns a `Supervisor` that starts an adapter when a watch gains interest and stops it on the last removal, backoff-restarts crashes, and on daemon restart resumes a watch iff an interested session is still alive — proved by that session's live Claude Code process ([ADR-0010](docs/adr/0010-resume-watches-on-restart.md)); a watch whose sessions are all gone is not resumed (no zombie poller). A session that ends — by `SessionEnd`, or by the TTL sweep reaping a hard-killed one — has its interests and subscriptions **suspended, not deleted**, and the `session-start` hook of a resume under the same id restores them and restarts the adapters; suspended state expires after 30 days ([ADR-0026](docs/adr/0026-suspend-watches-on-session-end.md)). Claude Code resumes sessions by id, so treating an end as permanent left every resumed agent deaf. After N consecutive crashes it gives up (marks the watch `failed`), but give-up is **not permanent**: the periodic sweep retries a `failed` watch once per interval while an interested session is still alive ([ADR-0011](docs/adr/0011-retry-failed-watches-on-sweep.md)), so a give-up caused by a transient upstream outage self-heals rather than needing a manual re-`watch`. **None of that is published, so adapter failure wakes no agent** ([ADR-0028](docs/adr/0028-adapter-failure-wakes-nobody.md), superseding [ADR-0023](docs/adr/0023-one-give-up-notice-per-outage.md)): a give-up is never terminal while the sweep retries it, and the persisted baseline means an outage delays news rather than dropping it. ADR-0023's once-per-outage notice and its `adapter_recovered` withdrawal flapped on an intermittent network. Do not add a supervisor-authored event back without a terminal state for it to announce. `mailbox status` shows `failed`. A finite adapter that exits **cleanly (code 0)** is treated as complete (marked `stopped`), NOT crash-restarted. The concrete adapter program is injected via a resolver; `serve`'s default `DefaultResolver` routes each watch kind to its adapter, so `stub` (card 09), `github-pr` (card 10), the two polled Slack kinds ([design/02](docs/design/02-slack-watch.md)), `slack-bot` ([design/04](docs/design/04-slack-bot-watch.md)) and `github-review-requests` ([design/03](docs/design/03-review-request-watch.md)) spawn a real adapter. The stub binary is resolved via `MAILBOX_STUB_ADAPTER_BIN`, the github-pr poller via `MAILBOX_GH_ADAPTER_BIN`, the Slack adapter (pollers and the bot listener) via `MAILBOX_SLACK_ADAPTER_BIN` (absolute-path overrides), or the adapter co-installed beside the bridge binary. The `github-pr` adapter shells out to `gh` (overridable via `MAILBOX_GH_BIN` for tests) and is **edge-triggered**: it baselines on the first poll and fires only on transitions (merge / conflict / reviews / CI / the head commit moving). A head move — new commits or a force-push, one edge per poll — is published on the PR's **push topic** `github.pr-push.<owner>/<repo>#<n>`, never on the PR topic, and the host binds a `github-pr` adapter to both topics; only a session that watched with `--push` is subscribed to it ([ADR-0036](docs/adr/0036-pushes-wake-only-sessions-that-ask.md)). The head comes from `headRefOid` on the `gh pr view` call the poll already makes, so it costs no extra request (whether the field changes that GraphQL call's point cost was not measured). Its three REST list calls are **conditional** (`If-None-Match` with the last `ETag`, held in adapter memory), so an unchanged list is a 304 GitHub does not bill ([ADR-0035](docs/adr/0035-github-list-polls-are-conditional.md)). Before that, every poll of every list was billed: 35 watches at 60 s come to about 6,300 calls an hour against a 5,000/hr limit (inferred), and `daemon.log` showed adapters giving up on rate limits every hour. Its baseline persists **through the bridge** (never adapter-side SQLite, ADR-0001): the supervisor injects the last persisted baseline into the adapter's spawn config and relays the adapter's `Baseline` protocol messages back to `adapter_baseline`, so a restart does not re-fire ([design/01](docs/design/01-mvp-github-watch.md)).
- **v0 network:** no TCP listen. CLI and/or user-scoped Unix socket only.
- **Language:** Rust for the bridge. Do not introduce Go.

See [ADR-0001](docs/adr/0001-rust-bridge-subprocess-adapters.md), [ADR-0002](docs/adr/0002-mvp-crate-stack.md).

## Crate map

| Path | Role |
|---|---|
| `crates/mailbox` | Bridge CLI binary |
| `crates/mailbox-protocol` | Shared publish/subscribe types |
| `crates/mailbox-harness` | Claude Code integration: hooks + skills install, hook payload parse |
| `adapters/` | External adapter processes |
| `docs/` | Numbered notes, ADRs, designs |

## Commands

Requires stable Rust via `rustup`. From the repo root:

```bash
cargo fmt --all --check                                    # CI gate; drop --check to format
cargo clippy --workspace --all-targets -- -D warnings      # CI gate
cargo check --workspace                                    # CI gate
cargo test --workspace                                     # CI gate
cargo run -p mailbox -- --help                             # see the CLI surface
```

Add crates with `cargo new` under `crates/` (or `adapters/` for adapter binaries) and register them in the workspace `Cargo.toml`. Add dependencies with `cargo add`, not by hand-editing version pins from memory.

### `mailbox` CLI surface (settled in card 06 / [ADR-0004](docs/adr/0004-cli-serve-daemon-and-socket.md))

The `mailbox` binary is the single entry point. `serve` is the daemon; every
other command except `doctor` is a one-shot Unix-socket client of it (`doctor`
reads Claude Code's registry and the process table, not the store, and needs no daemon at all).

| Command | What it does |
|---|---|
| `mailbox serve` | Long-lived daemon: owns the single writer + waker, binds `<db-dir>/mailbox.sock` (0600). |
| `mailbox publish <topic> [--body <json>] [--adapter <id>]` | Publish an event (daemon stamps the timestamp). **One rule** ([ADR-0018](docs/adr/0018-publish-has-one-rule.md)): the event goes to the topic and wakes every subscriber, **its author included** ([ADR-0014](docs/adr/0014-self-authored-events-wake-their-author.md)). It resolves no caller — an adapter, an agent and a script an agent spawned are identical here — so there is no refusal, no `--no-session`, and no author recorded on the event. |
| `mailbox subscribe <topic>` | Subscribe this session (baseline-on-subscribe). |
| `mailbox unsubscribe <topic>` | Unsubscribe this session. |
| `mailbox read [--limit <n>]` | Return unread events, advancing the cursor. |
| `mailbox watch github-pr <owner>/<repo>#<n> [--interval <secs>] [--push]` | Record watch + this session's interest, subscribe to the PR topic, and spawn the edge-triggered `github-pr` poller (card 10). It polls via `gh` and publishes merge / conflict / review / CI transitions; the watch reaches `running` with a pid. **`--push`** also subscribes this session to the PR's push topic, so it is woken when the head moves (`head_changed`, both SHAs in the body, subject `pushed: <old> → <new>` linking `<repo>/compare/<old>..<new>`) ([ADR-0036](docs/adr/0036-pushes-wake-only-sessions-that-ask.md)). Per session, never refused, and stated whole: a re-watch without it unsubscribes this session from pushes. The daemon echoes `push_topic`, and the CLI fails `--push` when an older daemon replies without one. |
| `mailbox unwatch github-pr <owner>/<repo>#<n>` | Drop this session's interest and unsubscribe from the PR topic and its push topic. |
| `mailbox watch stub <label> [--interval-ms <n>] [--count <n>]` | Record a `stub` watch + interest, subscribe to `stub.<label>`, and spawn the reference stub adapter (card 09), which publishes a synthetic event every `--interval-ms` (default 1000), `--count` times (`0`/default = forever). The one watch kind that spawns a real adapter today. |
| `mailbox unwatch stub <label>` | Drop this session's interest in the stub watch and unsubscribe. |
| `mailbox watch slack-channel <channel> [--interval <secs>] [--skip <filter>]…` | Watch a Slack channel's top level ([design/02](docs/design/02-slack-watch.md)): wakes on each new message, never on thread replies. `<channel>` is an id (`C…`, never a name) or a Slack link to the channel. Topic `slack.channel.<C>`. |
| `mailbox watch slack-thread <channel>/<ts> [--interval <secs>] [--skip <filter>]…` | Watch one Slack thread: wakes on each new reply. Also takes a Slack link to any message in the thread. Topic `slack.thread.<C>/<ts>`. Both Slack kinds run `mailbox-slack-adapter`, which polls with a bot token it reads from the macOS Keychain itself — the bridge never sees it ([ADR-0027](docs/adr/0027-adapter-secrets-live-in-the-keychain.md)). Message text is never in the event; the agent reads it through its own Slack access. **`--skip key=value[,key=value]`** (keys `user=<U…>`, `app=<A…>`; repeatable) drops a matching message in the adapter before it is published ([ADR-0029](docs/adr/0029-watch-filters-run-in-the-adapter.md)). `--skip user=<U…>,app=<the connector's A…>` skips that person's claude.ai-connector posts and keeps what they type (`A08SF47R6P4` in the tryrelevance workspace; not checked elsewhere). Filters are the **watch's**, stored on its row (`watch.filters`, schema v9) and shared by every session on it. The flag states the whole set, so a re-watch without it clears them. A different set is **refused** while another session holds interest. Otherwise it replaces the set and **respawns** the adapter, waiting for the old one to exit. The daemon echoes the recorded filters, and the CLI fails if they differ from what it sent, which is how a daemon that predates the field is caught. |
| `mailbox unwatch slack-channel <channel>` / `unwatch slack-thread <channel>/<ts>` | Drop this session's interest in the Slack watch and unsubscribe. |
| `mailbox watch slack-bot [--skip <filter>]…` | Watch the Slack app's bot: wakes on each @mention of it and each DM to it ([design/04](docs/design/04-slack-bot-watch.md), [ADR-0031](docs/adr/0031-the-bot-watch-listens-over-socket-mode.md)), through Slack's `app_mention` and `message.im` events over **Socket Mode**. So it wakes within seconds and covers thread replies (both measured). **One watch for both, because Slack sends each event to one of an app's connections; there is one bot watch per bridge.** Topic `slack.bot`, key `bot` in the `repo` column, interval 0 (a non-zero one is corrupt), `interval=push` in `status`. Runs `mailbox-slack-adapter` in its third mode (`kind: "slack-bot"`, `SLACK_BOT_CONFIG_KIND` in `mailbox-protocol`). That mode reads a second Keychain item, the app-level token `agent-mailbox.slack-app-token` (`xapp-`, scope `connections:write`). It opens the WebSocket itself (`tokio-tungstenite` + `native-tls`); Web API calls still go through `curl`. For each message it publishes, then persists the published `<conversation>/<ts>` keys as its baseline, then acks; a key already published is dropped. Edits, deletions, `hidden`, `bot_message` and the bot's own posts never wake. `--skip` behaves as for the other Slack kinds. **Limits:** a message sent while no connection has been open for more than a few minutes is lost (Slack retries at ~1 and ~5 min; no backfill), and two bridges on one Slack app split the messages between them. |
| `mailbox unwatch slack-bot` | Drop this session's interest in the bot watch and unsubscribe. |
| `mailbox watch github-review-requests <login> [--interval <secs>]` | Watch one GitHub user's review requests ([design/03](docs/design/03-review-request-watch.md)): wakes when an open PR **newly** asks `<login>` for a review, directly or through a team they are on (`review-requested:<login>`). Requests pending when the watch starts never wake, and a PR leaving the set (reviewed, closed, withdrawn) wakes nobody; a re-request after a review is a new entry and should wake again (inferred from GitHub's docs; not yet seen end to end). Topic `github.review-requests.<login>`; the login is lowercased, and `@me` is refused because a topic must name one person. Polls GitHub search through `gh`: one request per poll per 100 pending, against search's 30/min budget, which the `github-pr` pollers do not use. Runs the same `mailbox-github-pr-adapter` program in a second mode, picked by the config's `kind` ([ADR-0030](docs/adr/0030-review-requests-are-a-mode-of-the-github-adapter.md)). The event names and links the PR and never carries its title. What a woken agent does about it is that agent's business: the watch encodes no review policy. |
| `mailbox unwatch github-review-requests <login>` | Drop this session's interest in the review-request watch and unsubscribe. |
| `mailbox send <target> [--text <s>] [--body <json>]` | Message a peer agent: publish to its `agent.<id>` inbox with `from` stamped by the bridge. `<target>` is a bare session id or the full `agent.*` topic. Refuses an unregistered inbox rather than dropping the message into a void ([ADR-0007](docs/adr/0007-always-on-agent-inboxes.md)); there is no `--force`. The ONLY writer of an inbox topic — generic `publish` refuses `agent.*`. **The caller's session is OPTIONAL**: it is only the reply address, so a HUMAN at a terminal can poke an agent, and that message is stored with the `from` key **absent** (never a placeholder, and any caller-supplied `from` is stripped). Receivers must treat `from` as optional — no `from`, no reply. |
| `mailbox agents` | List the sessions with a registered inbox (who you can `send` to), each with `running` / `not running` read from the process table. `running` means the agent EXISTS, not that it can be woken — only `doctor` proves that. **The caller's session is OPTIONAL**: it only decides which row is marked `is_self`, so with no session every agent is listed and no row is marked. |
| `mailbox topics [--prefix <p>]` | List known topics with subscriber and event counts. A topic exists because something subscribed or published to it. |
| `mailbox history [--topic <t>] [--since <d>] [--limit <n>]` | **Look back through the log without consuming anything** ([ADR-0032](docs/adr/0032-history-reads-past-the-cursor-without-moving-it.md)). `read` advances the cursor in the same transaction that returns the events, so a turn that dies after the commit has consumed its mail without ever seeing it — and `status` then reports zero unread. This is the only thing that can hand those events back. Newest first, and each entry carries `read`: whether the CALLER has already consumed it, **absent** (never `false`) when there is no read-state to report. It advances NOTHING — observing mail is not reading it. **The caller's session is OPTIONAL**: with one it defaults to that session's subscribed topics and reports read-state against its cursors; `--topic` narrows to any single topic — **another agent's inbox included, because mailboxes are not private** — and with no session `--topic` is required. Neither a session nor a topic is refused: "the newest events across the topics belonging to nobody" has no answer, and picking one would be a guess returned as a result. `--since` takes a lookback with a mandatory unit (`90s`, `30m`, `2h`, `7d`); a bare number is refused rather than assumed. |
| `mailbox status` | **Who this session is, and whether anything can wake it** (id + `wake:` verdict + inbox topic — there is no separate `whoami`; this identity half is derived locally, so it still answers with the bridge down, saying `bridge: UNREACHABLE` and still exiting non-zero), plus watches (interest counts, lifecycle state + child pid when the supervisor is running one), this session's subscriptions and unread counts. Both `stub` and `github-pr` watches read `running` with a pid once their adapter is spawned. The subscription list is summarised by a `subscription_count` scalar (`subscriptions (N):` on the human line) so a Claude Code **status line** can read one number per prompt instead of measuring the list; it counts the session's own inbox topic, so an armed session with no watches reads 1. The `wake:` line is the SAME `doctor::reachability_of` verdict `subscribe`/`watch` refuse on ([ADR-0024](docs/adr/0024-status-reports-the-wake-verdict.md)) — an unreadable registry reads `unknown`, never a verdict — so the self-check can never contradict the refusal. The human `inbox:` label became `inbox topic:` there; the `inbox` **JSON key is unchanged**, because that status line reads it. **The caller's session is OPTIONAL**: the watch table is bridge-global — no session predicate, interest summed across every session — so a human at a terminal gets it with no `CLAUDE_CODE_SESSION_ID` at all, and is told in one line why the rest is missing. With no session the session half is **absent**, never blanked: `session`, `wake`, `inbox`, `subscriptions`, `subscription_count` and `unread` are omitted from `--json` rather than emitted as null or `0`, because a zero there answers "how many topics am I on?" for a caller who is nobody. With a session the document is unchanged — the half is `#[serde(flatten)]`ed, so `.subscription_count` stays where that status line reads it. |
| `mailbox doctor [--all] [--json] [--session ID]` | Report which sessions can be woken ([ADR-0021](docs/adr/0021-delete-the-sentinel-fallback.md)). A **read**, not a probe: reachability is two readable facts — is the process alive, and did Claude Code bind it an inbox socket. Verdicts: `reachable`, `no-inbox` (live but nothing can wake it — **the fault**, and only a session restart fixes it), `gone` (no live process — normal, NOT a fault). **Exits 1 if any session is a fault**, so a supervisor can gate on it. Unlike the probe it replaced, a session CAN measure itself, and there is no `busy` verdict — a mid-turn session is just as reachable, because a message queues rather than needing an edge to land on. Read-only and daemon-free. |
| `mailbox harness cleanup` | The `SessionEnd` hook target. **Suspends** the session's subscriptions + interests on the bridge (out of the live tables, kept aside for a resume — [ADR-0026](docs/adr/0026-suspend-watches-on-session-end.md)), stopping any now-orphaned adapter (feeds the card-08 refcount — no zombie poller outlives the session). Retries a transient bridge failure, then defers to the card-08 TTL sweeper. |
| `mailbox harness install-hooks [--settings <path>] [--mailbox-bin <path>]` | Merge the Claude Code `settings.json` hooks snippet — **two** hooks, and neither can wake a session: `session-start` (SessionStart, matcher `""` = **all sources**, so it re-fires on resume — ADR-0013) and `cleanup` (SessionEnd) — into `--settings <path>` if given (created if missing), else into `~/.claude/settings.json` **iff that file exists** (home from `AGENT_MAILBOX_HOME`, else `HOME`). With no such file (or no home) it **prints only** and says why: it must not conjure a `settings.json` on a machine with no Claude Code. The merge is atomic, idempotent and **non-destructive**: unrelated settings and foreign hooks are preserved; a settings file that cannot be read or parsed is an **error**, never treated as absent and overwritten; a symlinked settings.json is written **through**; the publish is a compare-and-swap, so a concurrent Claude Code write is re-merged rather than lost; the mode is preserved; the default path keeps a `.bak`. A re-run **replaces** our hook groups and sweeps every hook name we have ever installed, including the retired `wake`/`turn-end`/`turn-start` set (ADR-0021), so an upgrade cannot leave an exit-2 wake firing at a subcommand that no longer exists. The `--mailbox-bin` path is baked into `settings.json` **as given** — made absolute, but deliberately never canonicalised — so a package manager's stable symlink survives an upgrade (on a Homebrew install, pass `$(brew --prefix)/opt/mailbox/bin/mailbox`; resolving it would record the versioned Cellar path that `brew upgrade` deletes, killing the `SessionStart` hook silently and only for peer messages — ADR-0025). **Never touches `crossSessionInbound`.** |
| `mailbox harness install-skills [--skills-dir <path>]` | Install the Claude Code skill(s) **embedded in the binary** (`include_str!` of `skills/agent-mailbox/SKILL.md`, so no checkout is needed at runtime) to `<skills-dir>/<name>/SKILL.md`, defaulting to `~/.claude/skills`. Atomic (temp + fsync + rename) and idempotent — reports `created` / `updated` / `unchanged` / `replaced-symlink` per skill. **Self-healing**: a corrupt, non-UTF-8, or unreadable `SKILL.md` is replaced rather than erroring (so no `--force` exists). The other setup command; it writes nothing else under `~/.claude`. |
| `mailbox harness install-inbound [--settings <path>]` | **Opt-in, never implicit.** Set Claude Code's `crossSessionInbound: "accept"` so a `bypassPermissions` session can RECEIVE a peer-channel wake instead of holding it for an approval nobody is there to give (and dropping it after ~5 minutes). Same atomic, non-destructive settings merge as `install-hooks` — unrelated settings preserved, symlink written through, compare-and-swap publish, `.bak` on the default path — and it writes exactly one key, never a hook. Idempotent, and it reports what it found before changing it. It prints plainly what was widened: that session class then takes messages from any process running as the same user with no prompt, which is what lets the bridge wake an agent that acts without asking, and equally lets anything else running as you direct it. Prefer a per-session `--settings` file over user settings. **Do not run this on a user's behalf without them asking.** |

Conventions: **a session's own identity comes from `$CLAUDE_CODE_SESSION_ID` and
nowhere else** — no `--session` flag, no `MAILBOX_SESSION_ID`. Nothing in production
acts *as* another session, and the flag's main effect on agents was to let them bind a
phantom empty session via `--session "$MAILBOX_SESSION_ID"`. To run a command as a
named session by hand, prefix it: `CLAUDE_CODE_SESSION_ID=<id> mailbox status`.
(`mailbox doctor --session <id>` is a different thing and survives: it names a session
to *probe*.) The hooks are unaffected — they read `session_id` from the Claude Code
hook stdin JSON, which `mailbox harness session-start`/`cleanup` parse;
`session-start` then registers that session's always-on agent inbox and resumes the
watches its last `SessionEnd` suspended ([ADR-0026](docs/adr/0026-suspend-watches-on-session-end.md)).

**Requiring a session is per-command, and the test is "does this command need to know
whose?"** — not "is it a socket client?".

- **REQUIRED** for the genuinely session-scoped commands, where the caller *is* the
  subject: `read` (my unread, advances my cursor), `subscribe`, `unsubscribe`,
  `watch`, `unwatch`. Without an identity these have no meaning, so they fail with an
  error naming the variable.
- **OPTIONAL** where the identity buys an extra rather than the answer: `send`
  (stamps a reply address), `agents` (marks which row is you), `status` (adds
  your own half to a bridge-global watch table), and `history` (scopes the default
  view to your topics and decides whose read-state is reported; with `--topic` it
  needs neither). All four work with no session, which
  is what makes the **human workflow** possible — `mailbox status` to see what the
  bridge is doing, `mailbox agents` to look,
  `mailbox send <id> --text …` to poke, `mailbox history --topic …` to see what an
  agent was told, from an ordinary terminal with no
  `CLAUDE_CODE_SESSION_ID` at all. Advising a human to invent one for these would be
  nonsense: they are not acting *as* anyone, and for `status` an invented id also
  buys three confident answers about a session that has never existed.
- **NOT RESOLVED AT ALL** by `publish` (every publisher is the same publisher,
  [ADR-0018](docs/adr/0018-publish-has-one-rule.md)), `topics` (a global read), and
  `doctor` (it probes *named* sessions, and since [ADR-0021](docs/adr/0021-delete-the-sentinel-fallback.md)
  deleted the probe it does not read the ambient one at all — a session can measure
  itself).

A command that resolves a session it does not use is a bug of this class: it refuses
a workflow to enforce a field it then ignores. Adding one, check which bucket it is in.
`--json` (global) makes any command emit
machine-readable JSON on stdout; logs always go to stderr so JSON stays clean.
When the daemon is down, socket clients fail loudly (non-zero, "start it with
`mailbox serve`") rather than auto-spawning or opening the DB.

## Coding conventions

Follow the mikey-in-a-box skills when they apply (architecture, type-driven design, testing, tooling, logging, coding workflow). In short:

- Comment on **why**, not what; link external constraints.
- Prefer types that make invalid states unrepresentable; business errors in `Result`, not panics/exceptions.
- Validate untrusted input at the edge (CLI args, adapter messages) before it reaches core logic.
- Push deterministic checks into tooling (`fmt`, `clippy`, tests) rather than relying on review.
- Keep PRs small and focused.

## Docs

| Doc | Use when |
|---|---|
| [docs/00-index.md](docs/00-index.md) | Starting point / repo map |
| [docs/04-usage.md](docs/04-usage.md) | Install, hooks, the four-verb loop, `mailbox status` (getting started) |
| [docs/demo.md](docs/demo.md) | Runnable demo (`scripts/demo.sh`) + captured output; real-PR steps |
| [docs/migration-from-agent-ipc.md](docs/migration-from-agent-ipc.md) | Retiring the old `agent-ipc` skills; the replacement `skills/agent-mailbox` |
| [docs/01-wake.md](docs/01-wake.md) | The wake path (the inbox socket, the registry, the two hooks), the inbound permission gate, delivery cursors, other harnesses |
| [docs/02-tech-stack.md](docs/02-tech-stack.md) | Rust, subprocess→WASI, security process split |
| [docs/03-working-agreements.md](docs/03-working-agreements.md) | ADRs, designs, PRs, mikey-in-a-box install |
| [docs/adr/](docs/adr/README.md) | Decision log |
| [docs/design/](docs/design/README.md) | Subsystem designs |
| [docs/design/01-mvp-github-watch.md](docs/design/01-mvp-github-watch.md) | MVP GitHub watch / no zombie pollers (Implemented) |
| [docs/design/02-slack-watch.md](docs/design/02-slack-watch.md) | Slack channel and thread watches (Implemented) |
| [docs/design/03-review-request-watch.md](docs/design/03-review-request-watch.md) | GitHub review-request watch (Implemented) |
| [docs/design/04-slack-bot-watch.md](docs/design/04-slack-bot-watch.md) | Slack bot watch: @mentions and DMs over Socket Mode (Implemented) |

# ADR-0036: A PR's pushes go to their own topic, and only sessions that ask are woken by them

- Status: Proposed
- Date: 2026-12-03
- Design: [design/01](../design/01-mvp-github-watch.md)
- Related: [ADR-0022](0022-the-wake-carries-a-subject.md) (subjects),
  [ADR-0029](0029-watch-filters-run-in-the-adapter.md) (shared watch state),
  [ADR-0035](0035-github-list-polls-are-conditional.md) (quota)

## Context

Mikey's PR inbox reviewer agent briefs his review requests and marks the files that
don't need him as viewed. When the author pushes, GitHub drops the viewed mark on
every file the push touched, and new files arrive unviewed (the reviewer's report;
not checked against GitHub's documentation here). Nothing told the
reviewer that the PR had moved. Until this ADR, a `github-pr` watch woke on a merge,
a conflict, a new review, review thread or comment, and CI going red. A push that
stayed green woke nobody.

The reviewer reported a case on RelevanceAI/arg#9439: the head moved from
`c434be7caa` to `080560882b` with one test-only commit, no event arrived, and Mikey
found the test file unviewed. That is the reviewer's report. What was checked here is
that the head is now `080560882b…`.

Four questions shaped the design.

**Cost.** Mikey's REST quota is the scarce resource (ADR-0035). The adapter already
runs `gh pr view --json state,mergeable,statusCheckRollup,url` once per poll. Adding
`headRefOid` to that field list costs no extra request. Measured with gh 2.106.0:
`gh pr view --json headRefOid` returns the full 40-character SHA. That call is
GraphQL, not REST. Whether one more scalar field changes its point cost was not
measured. GitHub's documented cost model counts connections, not fields, so it
should not (inferred).

**Who is watching.** On 2026-12-03, 27 `github-pr` watches were running, each with
an interest of 1 (measured, `mailbox status`). 16 of the 27 PRs were authored by
the login `gh` runs as, which is Mikey's (measured with one GraphQL query). Which
session holds each interest was not measured. That the watching session of an
author's PR is the author's agent is inferred: it is the session that opened the
PR. For those
sessions, a push wake reports the push the session just made. That costs a turn,
and it cannot loop, because a push wake does not cause a push.

**Where to link.** A subject names the change and points at it (ADR-0022). The
useful place to point is "what this push changed". Measured on 2026-12-03 against a
public PR, rust-lang/rust#166927, whose head had been force-pushed:

| URL | Result |
|---|---|
| `/pull/166927/files/<old>..<new>`, old head gone from the branch | 404, "Commit range not found" |
| `/pull/166927/files/<parent>..<new>`, both on the branch | 200 |
| `/compare/<old>..<new>` | 200 |

The PR page's own "force-pushed … Compare" link was `/compare/<old>..<new>`
(measured, from its HTML). The adapter cannot tell a force-push from a fast-forward
without another request, so the link has to work for both.

**Shared watch state.** One adapter serves every session watching a PR
(design/01). ADR-0029 made filters a property of the watch, refused a change while
another session held interest, and respawned the adapter on a change. An opt-in
flag stored the same way would refuse in exactly the case the reviewer needs: an
author's agent watching without it, and the reviewer watching with it.

## Decision

1. **The adapter detects every head move and publishes it on a separate topic.**
   `gh pr view` now asks for `headRefOid`. The baseline gains `head`, the SHA last
   seen. A poll whose head differs fires one `head_changed` edge from the stored head
   to the observed one. Several pushes between two polls are one edge, and a
   force-push is a push like any other: the head is compared for equality, never
   ordered. The edge is published on the PR's **push topic**,
   `github.pr-push.<owner>/<repo>#<n>`, never on `github.pr.<owner>/<repo>#<n>`.

2. **A session opts in for itself.** `mailbox watch github-pr <pr> --push`
   subscribes the calling session to the push topic as well as the PR topic. That
   is an ordinary subscription, so it is per session, two sessions on one PR can
   choose differently, and nothing is refused. The watch row, the adapter and its
   config are the same either way, so changing the choice respawns nothing. The flag
   states the session's whole choice, as `--interval` does: a re-watch without
   `--push` unsubscribes that session from the push topic, and only that session.
   `unwatch` unsubscribes both topics. A suspended and resumed session gets its push
   subscription back with its others (ADR-0026), because it is just a subscription.

3. **The host binds a `github-pr` adapter to both topics.** The supervisor used to
   bind each adapter to one topic and reject a publish anywhere else (review item C).
   It now binds it to the watch's topics: the PR topic and its push topic for
   `github-pr`, one topic for every other kind. Another PR's push topic is still
   rejected.

4. **The event.** Body: `{"edge": "head_changed", "previous_head": <sha>, "head":
   <sha>, …}`, both full SHAs. Subject: `pushed: c434be7 → 0805608`, linking to
   `<repo>/compare/<old>..<new>`. The repository URL is the PR URL GitHub reported,
   minus `/pull/<n>`, so a GitHub Enterprise host stays right. A PR URL not shaped
   like that links to the PR's files tab instead. Commit messages are never quoted.
   The list of changed paths is not included: it would cost a request, and the
   reader can get it from the two SHAs.

5. **A baseline persisted before this ADR has no head.** Its first poll records the
   head and fires nothing, because which push it missed is unknowable. A head that
   is missing, null or not 40 or 64 lowercase hex in the `gh` response fails the
   poll as a transient parse error, like every other signal that drives an edge
   (review item A). A stored head that does not parse fails the injected baseline,
   which the adapter already treats as "re-baseline on the first poll".

6. **Ordering and CI.** Within a poll, `head_changed` is published first, since a
   push may be the cause of whatever else that poll sees, and a reader should meet
   the cause first. A new head whose CI is pending or has no checks yet is not a CI
   edge (CI fires only into failure), so the reset a push causes fires nothing on
   its own. A new head whose CI has already failed by the next poll does fire
   `ci_failure`, after `head_changed`. The CI rules are unchanged. (How often a push
   leaves CI pending at the next poll was not measured.)

## Consequences

- A reviewer that watches with `--push` is woken once per poll in which the head
  moved, with both SHAs and a link that shows what changed, including after a
  force-push.
- A session that watches without `--push`, which is every existing watch, sees no
  change in its wakes. Its adapter now stores one event per push on a topic nobody
  may be subscribed to. That is one small row per push per watched PR (inferred to
  be negligible next to the event log's other traffic; not measured).
- **Restarts, give-ups and the sweep's retry** all respawn the adapter with the last
  persisted baseline injected (design/01, ADR-0011). That baseline carries the head,
  so a respawned adapter does not see its first poll as a push (unit-tested by
  `the_head_survives_a_persist_and_reload`; the supervisor's injection is the
  existing design/01 path). A push during an
  outage is reported when polling resumes, as one edge from the last head seen. The
  existing at-least-once window applies: an adapter killed between publishing the
  edge and persisting the baseline publishes the same push again on restart.
- **Upgrade order.** A new adapter under an old daemon gets no `push_topic` in its
  config. It still tracks the head, so nothing is lost from the baseline, but it
  logs each push and does not publish it, because the old host would reject the
  publish. A new CLI against an old daemon would have `--push` silently ignored, so
  the daemon echoes the push topic it subscribed, and the CLI fails `--push` when
  the reply has none.
- A push topic's name is five characters longer than its PR topic's, and
  `GithubPr::new` now checks both against the 512-byte topic limit. GitHub names
  are far shorter than that, so no real PR is affected (inferred from GitHub's
  100-character name limits).
- A push that moves the head and then moves it back before the next poll is not
  seen. Nothing changed between the two polls the adapter can compare (by design;
  not exercised end to end).
- The compare view between two heads also shows changes merged in from the base
  branch, if the author merged or rebased onto it. That is what changed between
  the two heads, so the reviewer may have more to re-check than the author's own
  edits.

## Alternatives considered

- **Default on, on the PR topic.** Simplest, and it wakes the author's agent for its
  own pushes. 16 of the 27 running watches were on Mikey's own PRs (measured), so
  that would plausibly be most push wakes (inferred). Rejected.
- **Opt-in as watch state, like ADR-0029's filters.** A `--push` stored on the watch
  row, passed to the adapter, shared by every session. Any session that turned it on
  would turn it on for everyone on the watch. Under ADR-0029's rule, the reviewer's
  `--push` would be refused while the author's agent held interest. Last writer wins
  instead would let a plain re-watch silently turn it off for the reviewer. It also
  needs a schema migration and a respawn. Rejected for the per-session topic, which
  uses the subscription machinery the bus already has.
- **Suppress pushes by the PR's own author.** Fire `head_changed` only when the PR
  author is not the `gh` user. It guesses who wants pushes from who is logged in,
  misses a co-author pushing to Mikey's PR, and needs the viewer's login, which is
  another request per adapter start. Rejected.
- **Link to `/pull/<n>/files/<old>..<new>`.** It shows exactly the PR's files
  changed since the old head, and 404s after a force-push (measured). Rejected for
  the compare view.
- **Include the changed paths.** Needs the compare API, which is a REST request per
  push. The reviewer can make that request itself with the two SHAs. Not built.

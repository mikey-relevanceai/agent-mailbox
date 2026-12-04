# ADR-0037: A review-request watch's filters narrow its search query

- Status: Proposed
- Date: 2026-12-04
- Design: [design/03](../design/03-review-request-watch.md)
- Builds on: [ADR-0029](0029-watch-filters-run-in-the-adapter.md) (filters belong to
  the watch), [ADR-0030](0030-review-requests-are-a-mode-of-the-github-adapter.md)
  (review requests come from GitHub search)

## Context

Mikey's PR Inbox Reviewer holds `mailbox watch github-review-requests
mikey-relevanceai`. He is on broad GitHub teams: the reviewer reported `engineering`,
`infrastructure`, `api-node-codeowners` and `epd-skill-stewards` on 2026-12-02 (not
checked against the API; ADR-0030 had checked two other teams, `arg` and
`arg-core`). He reviews only `RelevanceAI/arg`, and
only requests that name him. Through the reviewer he said: "I don't care about
Relevance PRs, just drop them immediately."

ADR-0030 chose `review-requested:`, which also matches a request to a team the login
is on. That choice was made when the difference had never shown up in his data. It
has now:

- **Wakes** (measured by the agent-mailbox orchestrator on 2026-12-02): the topic
  `github.review-requests.mikey-relevanceai` had 370 events in 7 days. 310 were
  `RelevanceAI/relevance-api-node` and 60 were `RelevanceAI/arg`.
- **The pending set** (measured on 2026-12-02 with real searches as
  `mikey-relevanceai`): `review-requested:mikey-relevanceai` matched 144 open PRs, all
  in relevance-api-node. `user-review-requested:mikey-relevanceai` matched 0. So every
  pending request reached him through a team.
- **The cost of telling them apart today.** The event does not say whether a request
  named him, so the reviewer asks the GitHub REST API on every wake. That spends the
  shared 5,000/hr core quota, which hit zero twice on 2 Dec. The orchestrator measured
  the quota hitting zero. That these calls are a significant share of the spend is
  the reviewer's report, not measured here.

### What GitHub search does, measured

Search requests, all on 2026-12-02 as `mikey-relevanceai`:

| Query (after `is:pr is:open archived:false review-requested:mikey-relevanceai`) | `total_count` |
|---|---|
| (nothing more) | 144 |
| `repo:RelevanceAI/arg` | 0 |
| `repo:RelevanceAI/arg repo:RelevanceAI/relevance-api-node` | 144 |
| the two above plus 12 `repo:` qualifiers naming repos that do not exist (363 characters) | 144 |

- **Several `repo:` qualifiers OR together.** If they ANDed, the third row would be 0.
  GitHub's docs do not say this. Their only multi-repo example uses an explicit `OR`.
- **A repo that does not exist is silently ignored.** It is not an error and does not
  empty the result.
- **Qualifiers do not count toward the length limit.** GitHub's REST docs ("Limitations
  on query length") refuse a query "longer than 256 characters (not including operators
  or qualifiers)" or with "more than five `AND`, `OR`, or `NOT` operators". The
  363-character query worked. The filters add only qualifiers and no operators.
- **A PR that names the login and also requests a team counts as direct.**
  `relevance-api-node#25094` (closed) listed `mikey-relevanceai` in
  `requested_reviewers` and `engineering` in `requested_teams` (one REST call). It
  matched `user-review-requested:mikey-relevanceai team-review-requested:RelevanceAI/engineering`.
  That AND query matched 4 PRs, all closed. No open PR in both sets existed to check,
  so for open PRs this is inferred: nothing seen suggests search treats them
  differently.
- **`repo:` is case-insensitive.** On 2026-12-04, `repo:relevanceai/relevance-api-node`
  and `repo:RelevanceAI/relevance-api-node` both matched 151. The bridge lowercases
  repos, so this matters.
- **A recount on 2026-12-04** (search only): `review-requested:mikey-relevanceai`
  matched 147 open PRs, `team-review-requested:RelevanceAI/engineering` 144, and
  `user-review-requested:mikey-relevanceai` 4, all four in `RelevanceAI/arg`. Those
  four and `team-review-requested:RelevanceAI/engineering` together matched 0 open
  PRs, so the open-PR case of the previous bullet still could not be checked.
- **The 1,000-result cap is per query** (REST docs: "up to 1,000 results for each
  search"). A narrower query keeps further from it. Unfiltered, Mikey's queue is at 144.

## Decision

1. **The filters narrow the search query.** They do not filter the results. A
   review-request watch takes two flags:
   - `--repo <owner/repo>`, repeatable: one `repo:` qualifier each. This is an **allow
     list**: only these repos count, and none given means every repo. A Slack watch's
     `--skip` is the opposite, a deny list.
   - `--direct-only`: `user-review-requested:<login>` replaces
     `review-requested:<login>`.

   ```bash
   mailbox watch github-review-requests mikey-relevanceai --repo RelevanceAI/arg --direct-only
   # q = is:pr is:open archived:false user-review-requested:mikey-relevanceai repo:relevanceai/arg
   ```

   A PR the filters exclude is never fetched, never stored and never wakes anyone. It
   costs no extra request: the poll is still one search per 100 matching PRs.

2. **The types make splicing safe.** `GithubRepo` (in `mailbox-protocol`) is
   `<login>/<name>`: the owner follows `GithubLogin`'s rule, and the name allows
   letters, digits, `.`, `-` and `_`, excluding `.` and `..`. It is lowercased, so two
   spellings are one filter. Nothing that parses can carry a space, `:` or quote into
   the query. The CLI parses it, every decode re-parses it, and so does the adapter.
   The route is a named pair, `RequestRoute::{DirectOrTeam, Direct}`, not a bool.

3. **ADR-0029's sharing rule carries over unchanged.** The filters live on the watch
   row (`watch.filters`), not in its identity. The topic stays
   `github.review-requests.<login>`, and `unwatch` does not change. The flags state the
   whole set, so a re-watch without them clears the filters. A different set is
   refused while another session holds interest, and the error names the filters in
   force. Otherwise the set is replaced and the adapter is respawned. The daemon echoes
   what it recorded, and the CLI fails when an old daemon echoes nothing.

4. **A baseline records the query it answers.** If the injected baseline's query is
   not the adapter's current query, the first poll re-baselines silently. Changing the
   filters changes the set. Without this guard, a widened set would wake for every
   already-pending PR the old filters had excluded. This keeps design/03's rule that
   requests pending when a watch starts never wake: a filter change is a fresh start
   for the set. A baseline from before this ADR records no query. It was taken under
   the unfiltered query, the only one that code ran, and is read that way. So an
   unfiltered watch resumes across the upgrade without re-baselining.

5. **The event does not say how the request arrived.** No `requested_via` field.
   `--direct-only` removes the reason the reviewer wanted one. Doing it without a REST
   call per event would take a second search per poll, plus a diff of two sets that
   change independently between the two requests. That cost and complexity buy a field
   nobody has asked for once `--direct-only` exists. If one is needed later, the second
   search is the way to build it.

6. **Storage: the same column, no migration.** `watch.filters` holds a review-request
   watch's filters as a JSON object (`{"repos": [...], "route": "direct"}`, both
   optional), and `[]` for none. Writing `[]` rather than `{}` for none keeps an
   unfiltered row byte-for-byte what earlier daemons wrote and still read. The reader
   accepts `[]` or an object for this kind. Anything else is corrupt and fails the
   watch rather than running it unfiltered.

## Consequences

- With `--repo RelevanceAI/arg --direct-only`, Mikey's watch would have matched 0 of
  the 144 requests pending on 2026-12-02. On 2026-12-04 it would match the 4 direct
  `arg` requests out of 147 (inferred from the recount: the direct four are all in
  `arg`). Inferred: arg-only matched 0 and direct-only
  matched 0, and either alone excludes them. How much of the 7-day wake volume it
  removes is inferred from the 310 relevance-api-node events. How many of the 60 arg
  events named him directly was not measured.
- **Rolling it out may hit the refusal.** On 2026-12-02, `mailbox status` showed the
  live `github-review-requests mikey-relevanceai` watch with an interest of 2
  (measured). Which two sessions was not checked. Until the second session unwatches
  or asks for the same filters, the reviewer's re-watch with filters is refused.
- **A filter change can miss a request.** The respawned adapter's first poll
  re-baselines, so a request that arrived after the old adapter's last poll never
  wakes. The gap is at most one interval: 60 s by default (inferred from the respawn
  order).
- **A misspelt `--repo` silently matches nothing,** because GitHub ignores a repo that
  does not exist (measured above). Checking each repo would cost a core REST call. The
  flag's help says so instead.
- **A rollback fails loudly.** A daemon from before this ADR reads a filtered row as
  corrupt (its reader allows only `[]` outside the Slack kinds). Unfiltered rows still
  read. Inferred from that reader's code, not run.
- **An old adapter under a new daemon runs unfiltered.** An adapter from before this
  ADR ignores the unknown `filters` config field. The two ship together and the daemon
  spawns the adapter installed beside it. This happens only when
  `MAILBOX_GH_ADAPTER_BIN` points at an older binary.
- `status` shows the filters as `only=[--repo … --direct-only]`. Status JSON has a
  `filters` object: `{}` for none, and absent for every other kind.

## Alternatives considered

- **Filter the results in the adapter.** Fetch every request, then drop the ones the
  filters exclude. That costs search pages and counts toward the 1,000 cap, for no
  gain. `--direct-only` cannot even be decided from a search item, which has no
  reviewer fields (measured: one item's keys on 2026-12-04). Rejected.
- **Filters in the watch's identity or topic** (a filtered watch is another watch).
  For review requests the extra poll costs only search quota (30/min). The cost is the
  one ADR-0029 rejected: topics carrying a filter hash, and `unwatch` needing the
  filters to find the watch. One rule across kinds also beats two. Rejected.
- **`requested_via` on each event,** from `requested_reviewers` or `requested_teams`.
  That is one core REST call per event, the quota this work is meant to spare.
  Rejected. The second-search variant is in Decision 5.
- **Re-baseline only when the filters widen.** Narrowing can never let in an unseen
  PR, so it could keep the baseline. Telling narrowing from widening means comparing
  filter sets in the adapter, all to avoid a gap of at most one interval. Rejected.
- **`--team <slug>` to allow specific teams.** Nobody asked for it. ADR-0030 found
  `team-review-requested:` matching no PR for `arg` and `arg-core` on 2026-10-12. On
  2026-12-04 `team-review-requested:RelevanceAI/engineering` matched 144 open PRs
  (measured), so teams now matter. But what was asked for is fewer team requests,
  not a choice of them. Not built.

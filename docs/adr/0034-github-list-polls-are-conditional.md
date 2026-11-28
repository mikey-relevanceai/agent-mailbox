# ADR-0034: The github-pr adapter's list polls are conditional, with ETags held in memory

- Status: Accepted
- Date: 2026-11-29
- Design: [design/01](../design/01-mvp-github-watch.md)

## Context

Mikey's GitHub REST quota (5,000 an hour, shared with everything else he runs
through `gh`) kept running out. He asked whether the mailbox was part of the cause.
It was most of it (inferred: about 105 billed calls a minute from the mailbox, by
the count below, against 118 a minute observed in total).

Each `github-pr` adapter polls every 60 s by default, and all 35 running watches
used that default (measured: `watch.interval_ms` was 60000 on every row). A poll is one `gh pr view` (GraphQL,
billed against a separate quota) and three REST list calls: `pulls/N/reviews`,
`issues/N/comments` and `pulls/N/comments`. Each list call fetched the whole list,
and every one was billed. Measured on 2026-11-29:

- **Calls per poll:** four, three of them REST. Measured by running the adapter
  against a `gh` that logs its argv: 5 polls made 20 calls.
- **Load:** 35 `github-pr` watches were running (live `mailbox.db`, read-only). That
  comes to 35 × 3 × 60 = 6,300 billed REST calls an hour, more than the limit on
  its own (inferred from the per-poll count). `gh api rate_limit` showed 1,301 core
  calls used 11 minutes into a window, about 118 a minute.
- **Effect:** `daemon.log` logged an adapter giving up after exhausting its
  rate-limit retries in every hour from 2026-11-27T00Z to the time of measurement:
  1,615 give-ups on 28 Nov alone. Each give-up is an adapter exiting, which the
  supervisor restarts. So the hourly wave of restarts follows from the quota
  running out rather than being a separate fault (inferred from the give-up
  messages, which all name the rate limit).
- **No dead sessions to prune:** all 23 sessions holding interest in the 35 watches
  were alive in the process table, so pruning dead sessions would have saved
  nothing. 7 of the 35 watched PRs were closed, and none merged.

GitHub documents that "making a conditional request does not count against your
primary rate limit if a `304` response is returned and the request was made while
correctly authorized with an `Authorization` header"
([best practices](https://docs.github.com/en/rest/using-the-rest-api/best-practices-for-using-the-rest-api#use-conditional-requests-if-appropriate)).
`gh api` sends that header. Measured against a real list endpoint with gh 2.105.0:
a request with `If-None-Match` set to the list's `ETag` returned
`HTTP/2.0 304 Not Modified`, and two consecutive 304s reported the same
`X-RateLimit-Used`, so the second was not billed. `gh` exits 1 on a 304 and prints
`gh: HTTP 304` to stderr; with `--include`, stdout carries the status line and
headers.

## Decision

The adapter fetches each of the three lists with `gh api <path> --include`, and
after the first fetch sends `If-None-Match` with the `ETag` that list last returned.
A 304 reuses the highest id read from the last full body. A 200 is parsed as before,
and its tag and highest id replace the cached ones only once the body has parsed.

The status line on stdout decides the outcome, not `gh`'s exit code, because `gh`
exits 1 on a 304. Any other failure is classified from stderr exactly as before, so
a rate limit still backs off and a missing login is still fatal. A 304 to a request
that sent no tag, or output with no status line, is a transient parse error: the
poll is skipped and the baseline kept.

The tags live in the adapter's memory and are **not persisted**. A restarted adapter
pays one billed call per list on its first poll and is conditional after that.

## Consequences

- An unchanged list costs no core quota. A watch on a PR whose lists do not change
  goes from 180 billed REST calls an hour to 3 per adapter start, plus one per list
  change. How often the lists change between polls was not measured. The 35 watched
  PRs had at most 10 comments and 4 reviews each in total (measured), which
  suggests changes are a small share of polls (a guess).
- The `gh pr view` call is unchanged. It is GraphQL, which has its own 5,000-point
  budget and costs 1 point per poll.
- The test fakes for `gh` now answer list calls the way api.github.com does: framed
  with `--include` output, a checksum of the body as the tag, and a 304 when the
  caller sends the current tag.
- If the quota runs out anyway, every adapter restart costs three billed calls. The
  restarts this ADR saw were caused by the quota running out, so once the steady
  load is gone they should be rare (inferred).

## Alternatives considered

- **Persist the tags through the bridge** alongside the baseline. It would save
  three calls per restart, at the cost of a protocol and storage change for state
  that is only a cache. Not worth it while restarts are rare. Revisit if they are not.
- **Poll less often when nothing changes.** It still bills every poll and delays the
  first wake after a quiet spell. Conditional requests remove the cost without the
  delay.
- **One poller per repository, batching every PR into one GraphQL query.** It would
  move all of this to GraphQL, but it breaks one adapter per external entity
  (design/01, ADR-0030) and needs a new design. With conditional requests the
  per-PR adapters are cheap enough that it is not needed now.

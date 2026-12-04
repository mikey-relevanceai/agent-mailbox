#!/usr/bin/env bash
# The fake `gh` every GitHub test drives (MAILBOX_GH_BIN), shared by the adapter's
# own e2e tests and the bridge's, so the behaviour they emulate cannot drift apart.
#
# It dispatches on the subcommand (`pr` vs `api`, and for `api` on the endpoint
# path, which is always the argument after `api`), advances a per-sequence
# counter, clamps to the last fixture, and honours `@AUTH` / `@RATE` directive
# fixtures. Fixtures live in $MAILBOX_FAKE_GH_DIR named `<seq>.<i>` where
# seq is one of pr, reviews, issue_comments, thread_comments, search. Every
# `search` invocation's argv is appended to `search.args`, one argument per line.
# A direct-only search (`user-review-requested:` in its query) reads the
# `search-direct` sequence instead when a `search-direct.0` fixture exists, so a
# test can give the two queries different sets, as GitHub would.
#
# List endpoints answer like api.github.com under `--include`: a status line, an
# ETag (a checksum of the fixture), then the body; and `304 Not Modified` with
# exit 1 when the caller's If-None-Match matches. Each list answer's status is
# appended to `billing.<key>`, which tests read to count billed calls.
set -euo pipefail
dir="${MAILBOX_FAKE_GH_DIR:?MAILBOX_FAKE_GH_DIR must be set}"
case "${1:-}" in
  pr) key="pr" ;;
  api)
    case "${2:-}" in
      */pulls/*/reviews) key="reviews" ;;
      */issues/*/comments) key="issue_comments" ;;
      */pulls/*/comments) key="thread_comments" ;;
      search/issues)
        key="search"; printf '%s\n' "$@" >> "$dir/search.args"
        if [ -e "$dir/search-direct.0" ]; then
          case "$*" in *user-review-requested:*) key="search-direct" ;; esac
        fi ;;
      *) echo "fake-gh: unknown api path ${2:-}" >&2; exit 2 ;;
    esac ;;
  *) echo "fake-gh: unsupported invocation: $*" >&2; exit 2 ;;
esac
# NOTE: this counter read-then-write is NOT atomic. It is correct only because the
# adapter calls gh sequentially per key (one poll at a time); a future concurrent
# caller would need file locking here or the count (which the "no further API
# calls" assertions rely on) would silently under-count.
ctr="$dir/counter.$key"
i=0
if [ -f "$ctr" ]; then i="$(cat "$ctr")"; fi
max=0
for f in "$dir/$key".*; do
  [ -e "$f" ] || continue
  n="${f##*.}"
  case "$n" in (*[!0-9]*) continue ;; esac
  if [ "$n" -gt "$max" ]; then max="$n"; fi
done
use="$i"
if [ "$i" -gt "$max" ]; then use="$max"; fi
echo $((i + 1)) > "$ctr"
f="$dir/$key.$use"
if [ ! -f "$f" ]; then echo "fake-gh: missing fixture $f" >&2; exit 3; fi
directive="$(head -n1 "$f")"
case "$directive" in
  @AUTH) echo "gh: To get started with GitHub CLI, please run: gh auth login" >&2; exit 4 ;;
  @RATE) echo "gh: API rate limit exceeded for user ID 1" >&2; exit 1 ;;
esac
case "$key" in pr|search|search-direct) cat "$f"; exit 0 ;; esac
# A list endpoint, called with --include: answer like api.github.com. The tag is a
# checksum of the body, weak on a 200 and strong on a 304 as GitHub sends them,
# and each answer's status is appended to billing.<key>.
etag="\"$(cksum < "$f" | cut -d' ' -f1)\""
sent=""
for arg in "$@"; do
  case "$arg" in "If-None-Match: "*) sent="${arg#If-None-Match: }" ;; esac
done
if [ -n "$sent" ] && [ "${sent#W/}" = "$etag" ]; then
  echo 304 >> "$dir/billing.$key"
  printf 'HTTP/2.0 304 Not Modified\nEtag: %s\r\n\r\n' "$etag"
  echo "gh: HTTP 304" >&2
  exit 1
fi
echo 200 >> "$dir/billing.$key"
printf 'HTTP/2.0 200 OK\nEtag: W/%s\r\n\r\n' "$etag"
cat "$f"

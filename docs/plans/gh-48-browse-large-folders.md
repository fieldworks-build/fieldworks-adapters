# Plan: Read a folder with more than 1000 tags, a page at a time

Issue: #48 · Status: done · Accepted: 2026-12-26

## Intent
A caller can list every tag in a large OPC-UA folder over several `browse` calls. Today it gets the
first 1000 and `truncated: true`, with no way to reach the rest.

## What reading the code found
- **`browse_children()` already takes a limit** and follows the server's pages. Reading further means
  a higher limit and dropping what the caller has had.
- **A position can't be kept on the server.** Continuation points belong to a session, and the server
  may free them. The issue also rules out leaving one open between calls.
- **I found no promise in OPC UA Part 4 that a server lists children in the same order each time.** I
  checked the Browse, BrowseNext and ContinuationPoint sections by search, not the whole document.
  The test server's order was the same over 5 browses of 1200 tags.
- **The spec doesn't need to change first.** Adapters already have inputs Part I doesn't list, such
  as modbus-mcp's `scan` (`register_type`, `start_address`, `count`).

## Decisions (the issue's open questions)
- **`browse` gains an optional `offset`** (default 0): how many of the folder's children to skip.
- **The result gains `next_offset`** when there is more. No field means the end.
- **One level only.** `offset` with `depth` over 1 is an `INVALID_VALUE` error: a position in a list
  that spans many folders would mean re-reading them all.
- **An offset past the end** returns an empty list, not an error.
- **`get_node_tree` is unchanged.** Its description points to `browse` for large folders.

## Files that change
- `opcua-mcp/src/connection.rs`: `browse_page(session, node, offset)`, on top of
  `browse_children()`; repeated references are removed before counting.
- `opcua-mcp/src/server.rs`: the input, the result field and both descriptions.
- `opcua-mcp/src/connection/tests.rs`: tests, using the existing fake pages.
- `opcua-mcp/README.md`: an example. `CLAUDE.md`: the unit test count.

## Other repos
- **fieldworks-core:** `crawl_opcua()` follows `next_offset` (core#61). It works without this change,
  and reports the folder as cut short.
- **fieldworks-spec:** none required.

## Order of work
0. After #34, to keep the write fixes from waiting on this. They don't depend on each other.
1. `browse_page()` and its tests, then the tool, then docs.
2. Live check with 600, 1000, 1001 and 2500 tags, then `fieldworks test-adapter`.
3. `scripts/verify.sh`, review against `REVIEW.md`.

## Risks
- **A tag added or removed between calls** can shift the list, so one tag is missed or repeated.
  The description says so.
- **A server with an unstable order** would do the same on a larger scale, and nothing would show it.
- **Later pages cost more:** each call re-reads from the start, in requests of 500. The last page of
  10,000 tags takes about 20 requests.

## Rejected alternatives
- **Continue after a given NodeId:** notices if that tag was removed, but not a changed order, and is
  ambiguous when a folder links to a tag twice.
- **A name filter:** useful for finding one tag, but can't show that a list is complete.
- **Raise the cap:** moves the limit and makes every result larger for the model reading it.

## Proof
- Unit tests: first, middle and last page; exactly 1000; past the end; repeats across a page
  boundary; `offset` with `depth: 2` refused.
- Live with 2500 tags: three calls return each tag once, and 105 such calls in a row still work, so
  no continuation point is left open.
- Without `offset`, the entries match 1.1.2's.
- Conformance passes 16 of 16. `scripts/verify.sh` ends with `VERIFY OK`.

## Changes during build
- **Repeated links are kept, not removed.** 1.1.2 lists them, and removing them would have changed the
  entries for a call without `offset`. Each keeps its place, so an offset always means the same thing.
- A folder of exactly 1000 no longer says `truncated: true`. It is complete.
- The 105 calls were run as 36 full passes over the 2500-tag folder, 108 calls.

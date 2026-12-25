# Plan: Return every child in `browse` and `get_node_tree`

Issue: #44 · Status: done · Accepted: 2026-12-25

## Intent
opcua-mcp returns at most 500 children of a node and doesn't say that any are missing. Both tools
should return every child up to the 1000-node cap, and say so when a result is incomplete.

## What reading and running the code found
Against a scratch server, with opcua-mcp 1.1.1:

- **A folder of 1200 tags gives 500.** The server returns a continuation point for the rest, and
  opcua-mcp ignores it.
- **After 100 such calls, large folders come back empty.** Each ignored continuation point stays
  open on the server. That server allows 100 per session, then refuses the browse with
  `BadNoContinuationPoints`. opcua-mcp doesn't look at a node's browse status, so it reports no
  children and no error. Reconnecting clears it.
- **A node that doesn't exist looks like an empty folder**, for the same reason, in both tools.
- **A lost connection looks like an empty server in `get_node_tree`.** With the server stopped it
  returned `{"tree": {}, "node_count": 0}` as a success. Stopped halfway, it returned part of the
  tree, also as a success. `browse` returns `CONNECTION_ERROR`.
- **Normal nodes don't refuse a browse.** None of 3001 did, so a new error field won't clutter
  ordinary results.

## Decisions (the issue's open questions)
- **Fetch a node's pages one after another, before going deeper.** At most one continuation point is
  open at a time. If the cap stops the paging, the open one is released.
- **A child whose own children couldn't be read gets `children_error`**, in the standard error shape
  (`code`, `message`, `tag_id`), in both tools. `error` keeps its meaning from #38: the node's value
  couldn't be read. If only a later page fails, the children already read stay, beside
  `children_error`.
- **If the starting node can't be browsed, the call fails**: `TAG_NOT_FOUND` if it doesn't exist,
  otherwise `CONNECTION_ERROR`.
- **If a request itself fails, the whole call fails** with `CONNECTION_ERROR`, in both tools. That
  means the connection is gone or the server isn't answering, and part of a tree mustn't pass for
  all of it. `browse` works this way today.
- **`browse` gets a `truncated` field**, with the rule `get_node_tree` uses: true when the result
  reached 1000 nodes. Its result is also cut at exactly 1000. Today it can run past.

## Files that change
- `opcua-mcp/src/connection.rs`
  - `browse_children()` (new): all of one node's references, up to a limit. Used by `browse_flat()`
    and `browse_tree()`, which each have their own copy of the request today.
  - `collect_pages()` (new): the paging loop, taking the "next page" call as an argument so it can be
    tested without a server.
  - `browse_status_error()` (new): turns a node's browse status into a framework error.
  - `browse_flat()` returns whether it was cut short. `browse_tree()` returns a `Result`.
- `opcua-mcp/src/server.rs`: both handlers, and both descriptions.
- `opcua-mcp/src/connection/tests.rs`: the tests under "Proof".
- `opcua-mcp/sim/simulator.py`: `--large-folder N` adds a folder with N tags. Off by default, so the
  default fixture stays small.
- `README.md`, `opcua-mcp/README.md`: both rows. `CLAUDE.md`: the test count.

## Other repos and follow-ups
Each issue is drafted for review before filing.
- **fieldworks-core:** `crawl_opcua()` ignores `truncated`, so a topology built from a large server
  can miss equipment without saying so. It should warn, and do the same for `children_error`.
- **This repo:** a folder with more than 1000 tags still can't be read in full, because neither tool
  can start partway through. The result now says it is cut short.
- **This repo:** `get_server_info` still said `connected: true` after the server was stopped.

## Order of work
1. #43 merges first, because both change `browse_tree()`. Rebase on it.
2. Failing unit tests. Commit, then lock.
3. `browse_children()` and its two helpers, then both tools.
4. The simulator option and docs, then the live check.
5. Review against `REVIEW.md`, then a draft PR with `Closes #44`.

## Risks
- **Calls that looked successful now fail:** a starting node that doesn't exist, and a tree on a lost
  connection. That is the point, but a caller that relied on an empty result will see an error.
- **One slow folder can fail a whole tree**, if its request times out. The alternative is a tree with
  a hole in it. The caller can start lower with `root_node`.
- **Large servers reach the 1000-node cap sooner**, because big folders now count in full. A folder
  that comes early can crowd out later ones. `truncated` says so.
- **A server that never stops sending pages** can't loop forever: the cap ends it, and a page with no
  nodes but another continuation point is treated as a failed page.

## Rejected alternatives
- **Ask for unlimited references per request**: the server may still set its own limit, so paging is
  needed anyway.
- **Return the partial tree with a marker when the connection is lost**: easy to miss, and most of
  the markers would say the same thing.
- **Raise the 1000-node cap**: a separate question of response size.

## Proof
- Unit tests, failing first:
  - three pages are joined in order, and the loop stops at the last one
  - the limit cuts the result exactly, and the open continuation point is released
  - a later page that fails keeps the earlier nodes and reports the error
  - an empty page with a continuation point ends the loop as a failure
  - an unknown node maps to `TAG_NOT_FOUND`, another bad status to `CONNECTION_ERROR`, good to none
- `scripts/verify.sh` ends with `VERIFY OK`, and `fieldworks test-adapter` passes.
- Live, against the simulator:
  - with a folder of 600, both tools return all 600 and `truncated: false`
  - with a folder of 1200, both return exactly 1000 nodes and `truncated: true`
  - 105 browses in a row of the 1200 folder all return the same number
  - a starting node that doesn't exist, and a stopped server, return errors from both tools
  - without the large folder, the output is the same as before, apart from `browse`'s new field

## Changes during build
- `truncated` is also true when the limit cut a node's children but the total stayed under 1000. A
  second link to the same node, dropped in the tree, can cause that.
- If a later page fails for the starting node, the call fails. There is no node to put
  `children_error` on.

Results, with the build before this change as the baseline:
- Folder of 600: both tools returned all 600, `truncated: false`.
- Folder of 1200: both returned exactly 1000, `truncated: true`. 105 browses in a row each gave
  1000. 1.1.1 gave 500, and 0 from the 101st on.
- A starting node that doesn't exist: `TAG_NOT_FOUND` from both. A server stopped before or during
  the call: `CONNECTION_ERROR` from both, at once.
- A link to a deleted node gave `children_error` on that node in both tools. The simulator can't do
  this, so a scratch server did.
- Default simulator: trees and `browse` entries were the same as before. The comparison left out
  timestamps and the server's own status values, which change by themselves.
- `fieldworks test-adapter`: 16 of 16.

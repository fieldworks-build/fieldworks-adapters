# Plan: Keep every node in `get_node_tree` when siblings share a display name

Issue: #43 · Status: done · Accepted: 2026-12-25

## Intent
opcua-mcp's node tree is keyed by display name, so a sibling with the same name overwrites the
first, with everything under it. Every node the browse finds should be in the tree.

## What reading and running the code found
Against a scratch server, with opcua-mcp 1.1.1:

- **Objects are lost with their tags.** Of two `Pump` objects in one folder, only the second was in
  the tree. The first one's `Flow` was nowhere under that folder.
- **A node linked twice from the same parent is counted twice.** OPC-UA allows two references to one
  node. With today's keys the second copy overwrites the first, or an unrelated node of the same
  name.
- **The two together made `node_count` 659 for a tree of 654 nodes.**
- **fieldworks-core matches OPC-UA paths by looking for `Instance/Attribute` anywhere in the path**
  (`_has_opcua_match()` in `inference.py`). Text added after an attribute's name still matches. Text
  added after an instance's name doesn't.
- **`browse` isn't affected.** It returns a list.

## Decisions (the issue's open questions)
- **A duplicate's key gets its NodeId: `Pump (ns=2;s=P2)`.** The tree keeps its shape, and the key
  says which node it is.
- **The first one keeps its plain name.** Core then still matches at least one of them, as it does
  today. If every duplicate got a NodeId, a plant with two `Pump01` objects would lose the match it
  has now. The cost is that which one is plain depends on the server's order. `node_id` is on every
  node, so nothing depends on the key to identify one.
- **A second link to the same node from the same parent is skipped**, and not counted. The same node
  under a different parent stays, as today.

## Files that change
- `opcua-mcp/src/connection.rs`
  - `without_repeats()` (new): drops later references to a node already in the list.
  - `insert_child()` (new): inserts under the display name, or the name with the NodeId if it is
    taken. If that key is taken too, by a node whose display name is exactly that text, it adds the
    NodeId again until the key is free.
  - `browse_tree()` uses both.
- `opcua-mcp/src/server.rs`: the `get_node_tree` description says how duplicates are keyed.
- `opcua-mcp/src/connection/tests.rs`: the tests under "Proof".
- `opcua-mcp/sim/simulator.py`: a folder with two objects of the same name, each with a tag, and a
  second link to one of them.
- `README.md`, `opcua-mcp/README.md`: the `get_node_tree` row. `CLAUDE.md`: the test count.

## Other repos and follow-ups
- **fieldworks-core:** no change needed. `crawl_opcua()` returns more paths, and existing ones stay.
- **This repo, #44:** a folder with more than 500 children loses the rest, in `browse` and
  `get_node_tree`, with `truncated: false`. It has a different cause (the server's continuation
  point is ignored) and touches both tools.

## Order of work
1. Failing unit tests, with today's behavior moved into the two new functions. Commit, then lock.
2. The fix.
3. Simulator nodes and docs, then the live check.
4. Review against `REVIEW.md`, then a draft PR with `Closes #43`.

## Risks
- **Some keys change.** Where names repeat, the plain key now holds the first node, not the last. A
  caller that looked up that key gets a different node. It was getting an arbitrary one before.
- **The response grows** by the nodes that were missing. The 1000-node cap already counted them, so
  it is reached no sooner. Skipped second links free up some room.
- **NodeIds can contain `/`**, which core uses to join paths. Core only searches the joined text, so
  an extra `/` can't break a match.

## Rejected alternatives
- **Key every node by NodeId**: breaks core, which matches on names, and changes every tree.
- **Turn `children` into a list**: a cleaner shape, but it breaks every reader for a rare case.
- **Number the duplicates, `Pump (2)`**: the number means nothing and can change between calls.

## Proof
- Unit tests, failing first:
  - two nodes with one name are both in the result, the first under the plain name
  - three nodes with one name, and a node whose real name equals a generated key, are all kept
  - a repeated reference is dropped, and the same name with another NodeId isn't
- `scripts/verify.sh` ends with `VERIFY OK`, and `fieldworks test-adapter` passes.
- Live, against the simulator:
  - both same-named objects are in the tree with their tags
  - `node_count` equals the number of nodes in the tree
  - a subtree with no repeated names or links is identical to 1.1.1's
- `crawl_opcua()` from fieldworks-core returns the tags under both objects.

## Changes during build
None.

Results, against the simulator, compared with the released 1.1.1:
- Both `Mixer` objects were in the tree with their tags. 1.1.1 had only the first.
- `node_count` equaled the nodes in the tree at depths 2, 3 and 4. 1.1.1's was too high at each.
- Every other subtree was identical.
- `crawl_opcua()` returned one more path, the lost tag, and still returned all the others.
- `fieldworks test-adapter`: 16 of 16.

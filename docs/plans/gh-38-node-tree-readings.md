# Plan: Return a full reading for each value in opcua-mcp's `get_node_tree`

Issue: #38 · Status: done · Accepted: 2026-12-25

## Intent
With `include_values: true`, `get_node_tree` returns a bare `value` with no quality or timestamp.
Every variable node should carry the same reading `read_tag` gives, or say why it has none.

## What reading and running the code found
Against a scratch server, with opcua-mcp 1.1.0:

| Node | `get_node_tree` today | `read_tag` |
|---|---|---|
| Status `BadSensorFailure` | `"value": "Empty"` | the same value, `quality: bad` |
| Status `UncertainLastUsableValue` | `"value": 7.7` | 7.7, `quality: uncertain`, `stale: true` |

- **mqtt-mcp puts the reading's fields directly on the leaf**, not under a key of their own.
- **Browsing already makes one request per node**, variables included, down to the depth limit.
- **The tree is keyed by display name, so two siblings with the same name overwrite each other.**
  `node_count` counts both, but only the last one is in the tree. This happens with and without
  values. It's a separate bug, see "Other repos and follow-ups".

## Decisions (the issue's open questions)
- **The reading's fields go on the node, beside `node_id` and `node_class`**: `tag_id`, `value`,
  `quality`, `timestamp`, `units`, and `stale` when known. `value` stays where it is, so nothing
  that reads it breaks, and the shape matches mqtt-mcp's leaves.
- **A node that can't be read gets `error` instead**, in the standard shape (`code`, `message`,
  `tag_id`), with the code `read_tag` would return. A bad status is not an error: it is a reading
  with `quality: bad`, as in `read_tag`.
- **Values are still read one at a time.** Browsing makes at least as many requests, so batching
  the reads would at best halve the time of a tool that is documented as slow. It would also need
  handling for servers that refuse a batch, and for one bad node failing its whole batch.
- **modbus-mcp doesn't change.** Values in the tree are optional in the spec, and its parameter
  description already says `include_values` is unused.

## Files that change
- `opcua-mcp/src/connection.rs`
  - `reading_from_result()` (new): turns a read's result into a `Vqt` or an `AdapterError`. It holds
    the rules now inside `read_tag`: unknown node is `TAG_NOT_FOUND`, a failed request is
    `CONNECTION_ERROR`, everything else goes through `read_to_vqt()`.
  - `read_current()` (new): makes the request and calls it. Used by both tools.
  - `add_reading()` (new): puts a reading's fields, or its `error`, on a tree node.
  - `browse_tree()` uses them. It takes the topology's units by tag ID when values are wanted, in
    place of the `include_values` flag. It now asks for both timestamps, as `read_tag` does, so a
    server that sends only its own time isn't given ours.
- `opcua-mcp/src/server.rs`: `read_tag` uses `read_current()`, with the same output as today.
  `get_node_tree` passes the units. The `include_values` description says what comes back.
- `opcua-mcp/src/connection/tests.rs`: the tests under "Proof".
- `opcua-mcp/sim/simulator.py`: two nodes under `Pump01`, one with a bad status and one with a
  last-usable value.
- `README.md`, `opcua-mcp/README.md`: the `get_node_tree` row.

## Other repos and follow-ups
Each issue is drafted for review before filing.
- **This repo, first:** CI's OPC-UA conformance check fails without failing the job, and the
  fixture simulator crashes on asyncua 3. This fix is proved against that fixture, so CI is
  repaired first, in its own PR.
- **This repo, later:** siblings with the same display name overwrite each other.
- **fieldworks-core:** the conformance suite calls the tree without values, so it couldn't catch
  this. An issue to check that each value in a tree is a full reading.
- **fieldworks-spec:** v0.8's Compatibility row lists this gap. Update it once the fix is released.

## Order of work
1. The CI fix merges, and this branch is rebased on it.
2. Failing unit tests. Commit, then lock them.
3. `reading_from_result()` and `read_current()`, with `read_tag` moved onto them.
4. `add_reading()` and `browse_tree()`.
5. Simulator nodes, docs, then the live check.
6. Review against `REVIEW.md`, then a draft PR with `Closes #38`.

## Risks
- **`read_tag` changes while its code moves.** Its live output is compared before and after, for a
  good, a bad, an old and an unknown node.
- **The response gets bigger**, by roughly 150 bytes per variable, or 150 KB at the 1000-node cap.
  Values are off by default, and the spec already warns about the size.
- **A lost connection during a large tree is slow**, because each remaining request has to fail.
  That is so today and doesn't change.

## Rejected alternatives
- **Put the reading under a `vqt` key and keep `value`**: says the same thing twice, and differs
  from mqtt-mcp.
- **Move `value` into a `vqt` key**: breaks anyone who reads `value`, for no gain.
- **Leave out nodes that can't be read**: that is today's problem.

## Proof
- Unit tests, failing first:
  - a good, a bad and a last-usable result each put the right fields on the node
  - a failed request and an unknown node each put `error` there, with no `value`
  - the node's fields equal the `read_tag` reading for the same result
- `scripts/verify.sh` ends with `VERIFY OK`.
- `fieldworks test-adapter` passes against the simulator, with no `[FAIL]` line in the CI log.
- Live, against the simulator with values on: every variable node has a quality or an `error`, and
  the fields match `read_tag` for the same nodes. With values off, the output is identical to 1.1.0's.

## Changes during build
- The CI fix merged first, as #39 (PR 40).
- `CLAUDE.md`: the opcua-mcp test count, 36 to 39.
- The simulator's two new nodes carry a fixed timestamp, 2026-01-01, so they look as old as they
  are.

Results, against the simulator, compared with the released 1.1.0:
- `read_tag` returned the same output for a good, a boolean, a writable, a bad, an old and an unknown
  node, and for an invalid ID.
- The tree without values was identical (306 nodes).
- With values, all 216 variables had a quality, no `value` changed, and the five simulator nodes
  matched `read_tag` field for field.
- `error` on a node was shown by unit test only. The simulator has no way to fail one read.
- `fieldworks test-adapter`: 16 of 16.

# Plan: Confirm an MQTT write only when the broker acknowledges it

Issue: #31 · Status: done · Accepted: 2026-12-25

## Intent
`write_tag` reports a write as done only once the broker has it. Otherwise it returns an error,
says whether the outcome is known, and never sends the write later.

## What reading the code found
- **rumqttc reports both halves.** For each publish, the event loop yields
  `Outgoing::Publish(packet_id)`, then the broker's `PubAck(packet_id)`. Publishes leave in the
  order they were queued, so the first unnumbered write in line owns the next packet ID. Writes
  don't have to be sent one at a time, as the issue suggested.
- **A failed write can be sent later in two ways.** One queued during an outage waits in rumqttc's
  channel until the reconnect. One in flight when the connection drops is kept in
  `EventLoop::pending`, and is sent again if the broker kept the session (`clean_session: false`).
  Both can be emptied: `EventLoop::clean()` and `pending` are public.
- **An acknowledgement isn't permission.** In MQTT 3.1.1, PUBACK carries no result code. A broker
  that rejects a publish under its access rules may still acknowledge it.

## Decisions (the issue's open questions)
- **Match by queue order and packet ID**, as above. Writes can overlap.
- **Wait 5 s for the acknowledgement.** A constant, since the tool's inputs are fixed.
- **Four cases:**

  | What happened | Result | Audit entry |
  |---|---|---|
  | Broker acknowledged | The confirmation, as today | `"outcome": "acknowledged"` |
  | Not connected when called | `CONNECTION_ERROR`, "nothing was sent" | none |
  | Connection lost while waiting | `CONNECTION_ERROR`, "may or may not have been written" | `"outcome": "unknown"` |
  | No acknowledgement in 5 s | `TIMEOUT`, "may or may not have been written" | `"outcome": "unknown"` |

- **The audit log gains an `outcome` field.** An unknown write must leave a trace, because the
  equipment may have moved. Entries from before this change have no field and mean only that the
  write was queued. The README will say both.
- **No new conformance check in this change.** It would suit fieldworks-core, but its suite has no
  way to cut a connection mid-test. Offered as a separate issue.

## Files that change
- `mqtt-mcp/src/connection.rs`
  - `Writes`: the connected flag and the writes waiting for an acknowledgement, behind one mutex.
    - `send()` checks the flag, queues the publish and joins the line, all under the lock.
    - The event loop reports connects, outgoing packet IDs, acknowledgements and drops to it.
    - On a drop, still under the lock, it marks the connection down, empties rumqttc's queue of
      publishes, and tells every waiting write that its outcome is unknown. A write is therefore
      either queued before the drop and removed, or refused after it.
  - `log_write_audit()` takes the outcome.
- `mqtt-mcp/src/server.rs`: `write_tag` uses `Writes`. The wait and the audit entry run in their own
  task, so a caller that gives up can't leave a write unrecorded. Its description says what a
  confirmation means and that an unknown outcome should be checked by reading the tag, not by
  writing again.
- `mqtt-mcp/src/connection/tests.rs`, `mqtt-mcp/src/server/tests.rs`: tests first, then locked, as
  `fix-bug` requires.
- `mqtt-mcp/README.md`, `README.md`: the audit format and what a confirmation means. `CLAUDE.md`:
  the unit test count, and the conformance line on audit entries.

## Other repos
- **fieldworks-spec:** none required. A rule that a write is confirmed only after the endpoint
  acknowledges it would suit Part I. Optional, not filed.
- **fieldworks-core:** none required (see Decisions).
- **waterworks-ai:** none. It blocks `write_tag`.

## Order of work
0. Needs #30, which rewrites the same event loop. Branch from `main` once it is merged.
1. Failing tests, with the new functions added at today's behaviour. Commit, then lock.
2. `Writes` and the event loop.
3. `write_tag`, its task and the audit outcome.
4. The write reproduction from #29 on a real broker, then `fieldworks test-adapter`.
5. Docs, `scripts/verify.sh`, unlock, review against `REVIEW.md`.

A release is separate and yours to call.

## Risks
- **This is the write path.** A mistake could report a failed write as done, or the reverse. The
  tests drive the real event loop against a fake broker that can acknowledge, stay silent or
  hang up at a chosen point.
- **Writes take a round trip longer.** Milliseconds on a local broker.
- **Writes that used to "succeed" during an outage now fail.** That is the point, but callers will
  see new errors. It belongs in the release notes.
- **A caller may retry after an unknown outcome** and write twice. The message and the description
  say to read the tag first. Setting the same value twice is usually harmless; an event-style
  topic is the exception.
- **A timed-out write can still arrive.** If the network stalls without dropping, the message has
  left the adapter and can't be called back. That is why it is reported as unknown.
- **Broker access rules** can discard an acknowledged write (see above). The README says so. MQTT 5
  has a result code for this; the adapter connects with 3.1.1.
- **Deadlock.** The lock is a standard mutex, never held across an await.

## Rejected alternatives
- **One write at a time:** simpler to match, but a write that times out would hold up the next for
  5 s, and a late acknowledgement could be credited to the wrong write.
- **QoS 2:** guarantees a single delivery, but still says nothing about a lost connection, and not
  every broker or device supports it.
- **Read the tag back after writing:** many setpoint topics have no echo, and it would confirm the
  adapter's own message.
- **Audit an attempt before sending, then the outcome:** a fuller record, but two lines per write
  breaks anyone counting lines as writes.
- **Leave unknown writes out of the audit log:** the current rule allows it, but the record would be
  silent about equipment that may have moved.

## Out of scope
- opcua-mcp and modbus-mcp already wait for a response. They don't audit a write whose response was
  lost, which is the same gap on a smaller scale. Possible separate issue.
- `log_write_audit()` only logs an error if the file can't be written. Unchanged.

## Proof
- Tests against the fake broker, no real one needed:
  - Acknowledged: confirmation, one `acknowledged` entry.
  - Disconnected: `CONNECTION_ERROR` at once, no entry, and nothing arrives after a reconnect.
  - Hang-up after the publish: `CONNECTION_ERROR`, one `unknown` entry, and nothing is sent again
    after a reconnect, with `clean_session` true and false.
  - Silence: `TIMEOUT`, one `unknown` entry.
  - Two overlapping writes acknowledged in reverse order each get their own result.
  - A cancelled call still leaves its audit entry.
- Against Mosquitto:
  - One instance: 40 of 40 confirmed and received.
  - Two instances forced to share a client ID: every confirmed write arrived.
  - Broker stopped: every write refused, and none arrives when it comes back.
- `fieldworks test-adapter` passes.
- `scripts/verify.sh` ends with `VERIFY OK`.

## Changes during build
- On a drop, `Writes` also takes the publish and acknowledgement events that rumqttc had not yet
  handed over. rumqttc keeps them across a reconnect, where an old packet ID or acknowledgement
  could have confirmed a later write. A test for this was added after the locked tests passed.
- It also discards a publish rumqttc was holding back because its packet ID was still in use.
- No tests in `server/tests.rs`: `write_and_confirm()` holds the behaviour, so the tests sit beside
  it in `connection/tests.rs`.

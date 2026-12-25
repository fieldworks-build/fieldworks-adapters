# Plan: Let mqtt-mcp instances share a broker

Issue: #29 · Status: done · Accepted: 2026-12-25

## Intent
Two mqtt-mcp instances with default settings can use the same broker without disconnecting each
other. If two clients still end up with one ID, reconnects are spaced out and the cause can be
recognised.

## Reproduced (2026-12-25, `main` at 90cbaba, Mosquitto 2)
40 `write_tag` calls, 0.1 s apart, with a separate client counting what arrived:

| Setup | Reported written | Audited | Reached the broker |
|---|---|---|---|
| One instance | 40 | 40 | 40 |
| Two instances, default ID | 40 | 40 | **19** |
| Two instances, different IDs | 40 | 40 | 40 |

- The broker logged 8,173 takeovers during the run. In the clash, `get_server_info` said
  `connected`, with `last_error` "Connection closed by peer abruptly".
- **Why writes vanish:** `write_tag` reports success once the message is queued. When the
  connection drops, rumqttc keeps unacknowledged messages for the next one, then discards them
  if the broker has no saved session. With `clean_session` on, the default, it never has one.
- **With the broker stopped,** 5 of 5 writes were reported as written while it was down, and were
  delivered after it came back.

Different IDs remove this cause of lost writes. Any dropped connection can still lose one, so
`write_tag` needs its own fix (see Out of scope).

## Decisions (the issue's open questions)
- **Default ID: `fieldworks` plus 8 random hex characters**, chosen once per process. That is 18
  letters and digits, within what every MQTT 3.1.1 broker must accept. A host name would be
  easier to recognise, but clashes for two instances on one machine.
- **With `clean_session: false` and no `client_id`, keep today's fixed ID.** A saved session belongs
  to its ID. A new random one on every start would never find its session, and would leave an
  abandoned one on the broker each time. The README tells these users to set their own ID.
- **Deployments that restrict access by client ID** must set `options.client_id` to
  `fieldworks-mqtt-mcp`, or whatever they allow, before upgrading. This goes in the release notes.
- **Waiting for the broker's acknowledgement in `write_tag` is a separate issue.**

## Files that change
- `mqtt-mcp/src/connection.rs`
  - `default_client_id()`: generated once and kept for the process. It takes its randomness from
    the standard library's `RandomState`, so there is no new dependency.
  - `Reconnect`: decides how long to wait after a dropped connection. The first retry is
    immediate, then 0.25 s, 0.5 s, 1 s, 2 s and 5 s from there on. It resets only after a
    connection has lasted 10 s. Resetting on every successful connect would defeat it, because in
    a clash every connect succeeds.
  - `run_event_loop()`: uses it. When the connection drops within 10 s of connecting three times in
    a row, it logs one warning, and `last_error` says that another client may be using this ID,
    and names the ID.
- `mqtt-mcp/src/server.rs`: `connect` uses the default ID, and its description of `client_id` says
  what the default is and when to set one.
- `mqtt-mcp/src/connection/tests.rs`, `mqtt-mcp/src/server/tests.rs`: tests first, then locked, as
  `fix-bug` requires.
- `mqtt-mcp/README.md`: a short section on client IDs. `CLAUDE.md`: the unit test count.

## Other repos
- **fieldworks-spec, fieldworks-core:** none. The tool's inputs and result shapes don't change.
- **waterworks-ai:** none needed. It passes no ID, so it gets the fix by updating mqtt-mcp. Its
  `write_tag` is hidden from models and blocked at the aggregator, so the lost writes don't reach
  it; its setpoints go through control-mcp.

## Order of work
1. Failing tests, with the new functions added at today's behaviour. Commit, then lock.
2. The default ID, then `Reconnect`, then the warning.
3. The reproduction again on a real broker, then `fieldworks test-adapter`.
4. Docs, `scripts/verify.sh`, unlock, review against `REVIEW.md`.

A release is separate and yours to call. It could go out with #28 as 1.0.8.

## Risks
- **Slower recovery after a broker restart.** Retries reach 5 s apart after about 4 s of failures, so
  a broker that has been down a while may be noticed up to 5 s late. Today it is noticed at once,
  at the cost of a tight loop of connection attempts.
- **Calls made during the wait queue up**, as they already do while the broker is down. Reads then
  time out or return older values as `uncertain`. Writes are delivered late.
- **The warning can be wrong.** A flaky network also drops connections soon after they start, and
  MQTT 3.1.1 brokers give no reason. So the text says "may".
- **Broker logs show a new ID after each restart.** Setting `client_id` gives a stable one.
- **`connect` must still fail fast.** It returns on the first error, before any retry wait. A test
  covers it.

## Rejected alternatives
- **An empty client ID, so the broker assigns one:** allowed by MQTT 3.1.1, but brokers may refuse
  it, and the adapter couldn't name its own ID in logs or errors.
- **Require `client_id`:** breaks every existing caller, waterworks-ai included.
- **Only change the default and leave the reconnect loop:** two instances given the same ID by
  hand would still loop thousands of times a minute.
- **Add `client_id` to `get_server_info`:** useful, but it changes a result shape the spec defines.

## Out of scope
- **`write_tag` reporting writes that never arrive.** It should wait for the broker's
  acknowledgement and return an error without one, and refuse to write while disconnected. That
  changes when a write counts as done and what the audit log records, so it gets its own issue.
- Calls in progress when a connection drops lose their subscription. The next call subscribes again.

## Proof
- Tests, no broker needed:
  - The default ID is at most 23 letters and digits, the same on every call, and different in
    another process.
  - `options.client_id` is used exactly; `clean_session: false` without one gets the fixed ID.
  - Waits follow the sequence above, stay at 5 s, don't reset after short connections, and do
    reset after a 10 s one.
  - The warning appears on the third short connection, once, and names the ID.
  - `connect` to a closed port returns its error without waiting.
- Against Mosquitto:
  - Two default instances: 40 of 40 writes arrive, with no takeovers in the broker's log.
  - Two instances given the same ID: at most about one reconnect per second between them once
    backed off, and `last_error` names the likely cause.
  - Broker stopped and started: reconnected within about 5 s.
- `fieldworks test-adapter` passes.
- `scripts/verify.sh` ends with `VERIFY OK`.

## Changes during build
- Seven of the nine new tests failed first. The other two cover behaviour that was already right:
  an ID the caller sets is used exactly, and `connect` to a closed port fails at once.
- One test runs the event loop against a fake broker that accepts and drops every connection:
  354 connections in half a second before, 3 after.
- Against Mosquitto: two default instances, 40 of 40 writes arrived with no takeovers. Two
  instances given one ID, 13 takeovers in 20 s, and both named the ID in `last_error`. After a
  6 s outage the adapter reconnected 2.6 s after the broker came back. `test-adapter` passed
  while other instances used the same broker, with one skip (INVALID_VALUE) as in CI.

# Plan: Report a lost OPC-UA connection, and let `connect` recover from it

Issue: #49 · Status: done · Accepted: 2026-12-26

## Intent
When the server goes away, `get_server_info` says so and why, and `connect` makes a new
connection. Today the status stays "connected", and `connect` never returns.

## What reading the code found
Reproduced with the published 1.1.2 and a server killed after `connect`:

| Call after the loss | Result |
|---|---|
| `get_server_info` | `connected: true`, `last_error: null` |
| `connect` | no reply (stopped waiting after 20 s), even with the server back up |
| `disconnect` | no reply |
| `get_server_info`, `read_tag` after that `connect` | no reply |

- **Why `connect` hangs.** It closes the old session with `Session::disconnect()`, which waits for
  the state `Disconnected`. After a loss, async-opcua tries to reconnect once
  (`session_retry_limit(0)`). If that fails, its event loop ends in the state `Connecting`, so the
  wait never finishes.
- **Why everything else then hangs.** `connect` holds the connection mutex while it waits. Only
  restarting the adapter helps. The tool errors tell the caller to do the one thing that locks it up.
- **A second endless wait.** `wait_for_connection()` never returns if the event loop ends first, as
  async-opcua's docs warn. `connect` calls it without a time limit.
- **A short drop already heals.** With the server still listening, the one retry succeeded and reads
  worked again. No write was sent twice.
- **The state is available.** `EventLoop::enter()` yields `ConnectionLost(code)`,
  `ReconnectFailed(code)` and `Reconnected`. The adapter uses `spawn()`, which drops them.

## Decisions (including the issue's open questions)
- **Follow the event loop's own events**, in a task that keeps the current state and last error, as
  mqtt-mcp does.
- **States:** `connected`; `connecting` during the retry; `error: <code>` once the retry has failed.
  `connected` is true only for the first. `last_error` stays after a reconnect, as in mqtt-mcp.
- **Closing never blocks.** Take the connection out of the mutex, release the mutex, then close it
  with a 2 s limit, or skip straight to stopping the task if its loop has ended.
- **`connect` has one time limit**, its existing `timeout_ms` (default 10 s), and returns `TIMEOUT`.
- **Tools say what to do.** Once the connection is lost for good, they return `CONNECTION_ERROR`
  "connection lost (<code>): call connect again" without trying the network.
- **Still one retry.** Retrying for ever is a separate choice, and `connect` now works.

## Files that change
- `opcua-mcp/src/connection.rs`: a `Status` (state, last error) fed by the event-loop task;
  `establish_session()` waits for the connection within the limit; `close()` with its own limit.
- `opcua-mcp/src/server.rs`: `connect`, `disconnect` and `get_server_info` use them; the tools fetch
  their session through one helper that checks the state.
- `opcua-mcp/src/connection/tests.rs`: tests first, then locked.
- `opcua-mcp/README.md`: the connection states. `CLAUDE.md`: the unit test count.

## Other repos
none required. A conformance check would need the suite to cut a connection, which it can't.

## Order of work
1. Failing tests. Commit and lock.
2. The status task, then `close()` and the limits, then the tools.
3. The reproduction above on a real server, then `fieldworks test-adapter`.
4. Docs, `scripts/verify.sh`, unlock, review against `REVIEW.md`.

## Risks
- **Reporting a healthy connection as lost** would stop every read. State comes only from the
  library's events, and the short-drop case is in the proof.
- **Overlapping `connect` calls.** The mutex no longer covers the whole call. The later one to
  finish wins and closes the one it replaces.
- **A frozen server still looks connected.** If the network stalls without closing, nothing reports
  a loss, and a read waits up to 60 s, the library's default. Not fixed here.

## Rejected alternatives
- **Check `JoinHandle::is_finished()` only:** a much smaller change, but it knows neither the reason
  nor the retry in progress.
- **Only fix the status, as the issue asks:** it would tell the caller to reconnect, and reconnecting
  would lock the adapter.
- **Clear the connection on any error, as modbus-mcp does:** throws away a session that heals itself,
  and its `last_error` with it.

## Proof
- Unit tests: each event gives the right state; closing a connection whose loop has ended returns at
  once; waiting for a connection whose loop ends returns an error.
- Live, server killed: `get_server_info` says not connected with a reason; `connect` returns an error
  within its limit while the server is down, and works once it is back; `disconnect` returns.
- Live, short drop: reads work again and the state returns to `connected`.
- Conformance passes 16 of 16. `scripts/verify.sh` ends with `VERIFY OK`.

## Changes during build
- `futures-util` is now a direct dependency, for reading the event stream. It was already in the lock
  file through async-opcua.
- `connect` can take up to 2 s longer than `timeout_ms`, the limit for closing an old session on a frozen
  server. Measured: 5.0 s with `timeout_ms: 3000`.
- `discover_tags` still works after a loss. It only reads topology.yaml.

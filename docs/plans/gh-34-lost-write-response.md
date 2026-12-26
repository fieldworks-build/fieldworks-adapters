# Plan: Log a write whose response was lost, in opcua-mcp and modbus-mcp

Issue: #34 · Status: done · Accepted: 2026-12-26

## Intent
A write that may have reached the equipment always leaves an audit entry, and the caller is told the
outcome is unknown. mqtt-mcp has worked this way since #31.

## What reading the code found
Reproduced with a proxy (OPC-UA) and a fake device (Modbus) that take the write and lose the reply:

| Adapter | What happened | Result today | Audit entry | Reached the equipment |
|---|---|---|---|---|
| opcua | connection closed | `CONNECTION_ERROR`, no warning | none | yes, read back 33 |
| opcua | no reply | `CONNECTION_ERROR` after 29 s, no warning | none | yes, read back 44 |
| modbus | connection closed | `CONNECTION_ERROR`, no warning | none | yes |
| modbus | no reply | `TIMEOUT` after 5 s, no warning | none | yes |
| modbus | gateway exception 0x0B | `CONNECTION_ERROR`, no warning | none | gateway only; device unknown |

- **Neither library sends a write again.** async-opcua fails the requests in flight when a connection
  closes, then reconnects without them: the proxy saw one request. tokio-modbus never reconnects.
- **Neither can prove "never sent" after an error.** Both return the same error for a request still
  queued and one already sent. Only a connection known to be down *before* the call is certain.
- **A refusal can also be an unknown.** A server or gateway may answer that *it* got no reply from
  the device.
- **After a Modbus timeout, the next call fails too.** The late reply is still in the socket, so the
  next read gets "mismatching headers", and the connection is dropped then.

## Decisions (including the issue's open questions)
- **The same four cases as mqtt-mcp:**

  | What happened | Result | Audit entry |
  |---|---|---|
  | Confirmed | the confirmation, as today | `"outcome": "acknowledged"` |
  | Connection known to be down | `CONNECTION_ERROR`, "nothing was sent" | none |
  | Any later connection error | `CONNECTION_ERROR`, "may or may not have been written" | `"outcome": "unknown"` |
  | No reply in time | `TIMEOUT`, same warning | `"outcome": "unknown"` |

- **Refused by the equipment:** the error as today, no entry, unless the answer means the device's
  reply is missing. Those count as unknown:
  - OPC-UA: `BadTimeout`, `BadCommunicationError`, `BadNoCommunication`, `BadConnectionClosed`.
  - Modbus: 0x04 device failure (it failed while doing it), 0x05 acknowledge (still working on it),
    0x0B no response from the target.
- **When in doubt, unknown.** An entry for a write that never left is a smaller error than silence
  about one that did.
- **Time limits:** Modbus keeps 5 s. opcua-mcp gets 10 s, against up to 60 s now.
- **modbus-mcp drops the connection after a write times out**, so a late reply can't fail the next
  call. The caller connects again, as after any other connection error.
- **The write runs in its own task**, so a cancelled call is still logged.
- **The audit code stays in each adapter.** Sharing it would add file access and a date library to
  `fieldworks-adapter-core`, a published crate of types.

## Files that change
- `opcua-mcp/src/connection.rs`, `modbus-mcp/src/connection.rs`: `WriteOutcome`, `audit_entry()`, and
  a function that sorts a write's result into confirmed, refused or unknown.
- `opcua-mcp/src/server.rs`, `modbus-mcp/src/server.rs`: `write_tag` uses them. Its description says
  to check an unknown write by reading the tag, not by writing again.
- Both `connection/tests.rs`: tests first, then locked.
- `README.md`, `opcua-mcp/README.md`, `CLAUDE.md`: the audit rule now covers all three adapters.

## Other repos
- **fieldworks-spec:** none required. Part I could require an entry for an unknown outcome, since all
  three adapters would then do it. Optional, not filed.
- **waterworks-ai:** none. It blocks `write_tag`.

## Order of work
0. Needs #49, which provides "known to be down".
1. Failing tests with today's behaviour moved into the new functions. Commit and lock.
2. opcua-mcp, then modbus-mcp.
3. The reproduction above, then `fieldworks test-adapter` for both.
4. Docs, `scripts/verify.sh`, unlock, review against `REVIEW.md`.

## Risks
- **This is the write path.** A mistake could report a failed write as done, or the reverse. Every
  row above is a test, and only a good reply can confirm.
- **Callers may retry an unknown write.** The message and description say to read the tag first.
- **More entries than before.** Anyone counting lines as successful writes must check `outcome`. It
  belongs in the release notes.
- **A slow OPC-UA write that took over 10 s** now ends as unknown.

## Rejected alternatives
- **Read the tag back and decide:** the value may not have settled, or something else may have
  written it. That judgement belongs to the caller.
- **Log an attempt before sending:** two lines per write, rejected in #31 for the same reason.
- **Move the audit code to `fieldworks-adapter-core`:** see Decisions.

## Out of scope
- `GoodCompletesAsynchronously`, an OPC-UA success that means "accepted, not finished". Still
  reported as confirmed. Worth its own issue if a real server returns it.

## Proof
- Unit tests for every row of both tables, a cancelled call, and existing audit fields unchanged.
- Live: each reproduction row now gives the warning and one `unknown` entry, the server sees one
  request, and a Modbus read works after `connect`.
- Conformance passes for both. `scripts/verify.sh` ends with `VERIFY OK`.

## Changes during build
- **opcua-mcp also refuses a write while a drop is being retried**, "nothing was sent". The write couldn't
  have gone out, and waiting for the retry would hide the drop.
- `REVIEW.md` says the audit rule too, so it changed with `CLAUDE.md`.

# opcua-mcp

MCP server exposing OPC-UA as a [FieldWorks](https://github.com/fieldworks-build/) nine-tool industrial protocol adapter, built on [async-opcua](https://crates.io/crates/async-opcua) 0.18.

Gives AI agents structured, uniform access to OPC-UA server data — the same nine-tool MCP surface as every other FieldWorks adapter (MQTT, Modbus, ...), so agents can connect, browse, read, write, and inspect server state with identical tool calls regardless of protocol.

## Install / build

```bash
cargo install opcua-mcp
# or, from the workspace:
cargo build -p opcua-mcp
```

## Run

```bash
RUST_LOG=info opcua-mcp
```

The server speaks MCP over stdio — wire it up in your MCP client config.

## Connect

```json
{ "host": "opc.tcp://localhost:4840" }
```

Or with security:

```json
{
  "host": "192.168.1.10",
  "port": 4840,
  "options": {
    "security_mode": "SignAndEncrypt",
    "security_policy": "Basic256Sha256",
    "username": "operator",
    "password": "secret"
  }
}
```

`connect` gives up after `timeout_ms` (default 10000).

### Connection state

`get_server_info` reports `connection_state`:

| State | Meaning |
|-------|---------|
| `connected` | Ready |
| `connecting` | The connection dropped, and the adapter is trying once more |
| `error: <status>` | That failed. Every read, browse and write returns `CONNECTION_ERROR` until you call `connect` again |
| `disconnected` | `connect` hasn't been called, or `disconnect` was |

`last_error` keeps the latest failure, even after the connection recovers. A server that freezes without closing the connection still shows as `connected`.

## Tag IDs are OPC-UA NodeId strings

```
ns=2;s=Pump01.FlowRate        ← string identifier
ns=2;i=1001                   ← numeric identifier
ns=0;i=85                     ← Objects folder (browse start)
```

Use `browse` or `get_node_tree` to discover NodeIds on an unfamiliar server. Use `discover_tags` if a `topology.yaml` is present.

## The nine tools

Two are protocol-specific:

| Tool | Description |
|------|-------------|
| `connect` | Establish a connection to the server |
| `disconnect` | Cleanly close the connection |
| `discover_tags` | Return tagged metadata from topology.yaml or scan cache |
| `browse` | Browse child nodes from a starting NodeId, configurable depth (default 1, max 5). Hard cap 1000 nodes a call; `truncated` is true if some may be missing ([large folders](#folders-with-more-than-1000-tags)) |
| `get_node_tree` | Recursive nested address space dump from a root NodeId (default depth 3, hard cap 1000 nodes; `truncated` is true if some may be missing). With `include_values`, each variable node also has the fields `read_tag` returns, or `error` if it can't be read. When siblings share a display name, all but the first also have their NodeId in the key |
| `read_tag` | Read current value with VQT envelope. Carries `stale` when the server's status says whether the value is old |
| `read_tag_history` | Fully implemented via OPC-UA HistoricalAccess; returns `HISTORY_UNAVAILABLE` if the server doesn't expose history for the node |
| `write_tag` | Write a setpoint with operator attribution and audit log entry |
| `get_server_info` | Server metadata, connection state, capability list |

## Folders with more than 1000 tags

`browse` returns up to 1000 of a node's children. If there are more, the result has a `next_offset`. Pass it as `offset` to get the next page, until a result has none:

```json
{ "node_id": "ns=2;s=Large" }
{ "node_id": "ns=2;s=Large", "offset": 1000 }
```

`offset` only works with `depth` 1. Pages count from the start of the server's own list, so a tag added or removed between calls can be missed or repeated.

## Optional topology.yaml

Same schema as mqtt-mcp, with NodeId strings as `tag_id` values:

```yaml
tags:
  - tag_id: "ns=2;s=Pump01.FlowRate"
    name: "Pump 01 Flow Rate"
    units: "m3/h"
    data_type: "float"
    writable: false
    process_area: "raw_water"
    equipment_id: "pump_01"

write_permissions:
  "ns=2;s=Pump01.SpeedSetpoint":
    min: 0.0
    max: 60.0
    units: "Hz"
```

## Write audit log

Every write that may have taken effect appends a JSON line to `write_audit.jsonl` in the working directory:

```json
{"timestamp":"2026-12-26T16:19:26.864Z","tag_id":"ns=2;s=Pump01.SpeedSetpoint","value":33.0,"units":"Hz","operator_id":"ops-team","reason":"demand response adjustment","outcome":"acknowledged"}
```

| What happened | `write_tag` returns | `outcome` in the log |
|---|---|---|
| The server confirmed it | the confirmation | `acknowledged` |
| The server rejected it | the matching error | no entry |
| The connection was already down | `CONNECTION_ERROR`, "nothing was sent" | no entry |
| The request failed, or the server got no answer from the device | `CONNECTION_ERROR` or `TIMEOUT`, "may or may not have been written" | `unknown` |
| No answer in 10 seconds | `TIMEOUT`, "may or may not have been written" | `unknown` |

After an `unknown` outcome, read the tag before writing again. The adapter never resends a write. Entries without an `outcome` were written before this field existed, when only confirmed writes were logged.

## Local testing without hardware

`sim/` ships a fixture OPC-UA server (asyncua-based):

```bash
pip install -r sim/requirements.txt
python sim/simulator.py --port 4860
```

`sim/topology.yaml` matches the simulator's fixture nodes (`Pump01.FlowRate` = 312.7, historized with a few seed points; `Pump01.Running` = true; `Pump01.SpeedSetpoint` writable 0-60) — copy it next to the binary to exercise `discover_tags`, `write_tag`, and `read_tag_history` against known values. Connect with `--host 127.0.0.1`, not `localhost` (see known limitation below).

## Known limitation

`async-opcua`'s TCP transport only tries the first DNS-resolved address for a hostname and doesn't fall back — on Linux, `localhost` resolves to `::1` first, so connecting by that name fails unless something is actually listening on IPv6. This lives inside the `async-opcua` crate itself, not opcua-mcp's code; use a literal IP when in doubt.

## Security note

When using `Sign` or `SignAndEncrypt`, the adapter auto-generates a self-signed certificate in `./pki/`. The server must trust this certificate before the connection will succeed. For `SecurityMode::None`, certificate validation is skipped automatically.

## Testing

75 pure-logic unit tests require no server:

```bash
cargo test -p opcua-mcp
```

Integration tests against a live server are gated behind an env var:

```bash
OPCUA_TEST_HOST=opc.tcp://localhost:4840 cargo test -p opcua-mcp
```

## Related

- [fieldworks-adapters](https://github.com/fieldworks-build/fieldworks-adapters) — workspace source and the full adapter conformance spec
- [fieldworks-adapter-core](https://crates.io/crates/fieldworks-adapter-core) — shared types this crate is built on

## License

Apache-2.0

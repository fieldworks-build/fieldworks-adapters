# mqtt-mcp

MCP server exposing MQTT as a [FieldWorks](https://github.com/fieldworks-build/) nine-tool industrial protocol adapter.

Connects to any MQTT v3.1.1 or v5.0 broker and gives AI agents structured, uniform access to tag data — the same nine-tool MCP surface as every other FieldWorks adapter (OPC-UA, Modbus, ...), so agents can connect, discover tags, read values, write setpoints, and inspect server state with identical tool calls regardless of protocol.

## Install / build

```bash
cargo install mqtt-mcp
# or, from the workspace:
cargo build -p mqtt-mcp
```

## Run

```bash
RUST_LOG=info mqtt-mcp
```

The server speaks MCP over stdio — wire it up in your MCP client config.

## The nine tools

| Tool | Description |
|------|-------------|
| `connect` | Establish a connection to the broker |
| `disconnect` | Cleanly close the connection |
| `discover_tags` | Return tagged metadata from topology.yaml or scan cache |
| `scan` | Wildcard subscribe + timed collect |
| `get_topic_tree` | Full topic tree dump via a 10s wildcard scan |
| `read_tag` | Read current value with VQT envelope |
| `read_tag_history` | Always returns `HISTORY_UNAVAILABLE` — MQTT has no native history |
| `write_tag` | Publish a setpoint with operator attribution and audit log entry |
| `get_server_info` | Server metadata, connection state, capability list |

## Client ID

A broker drops a client when another connects with the same client ID. So each time mqtt-mcp starts, it picks its own: `fieldworks` plus 8 random characters. Set `options.client_id` in `connect` when:

- the broker only admits known client IDs. Up to 1.0.7 the default was always `fieldworks-mqtt-mcp`; pass that to keep it.
- you set `clean_session: false`. The broker files the saved session under the client ID, so it has to be the same each time. The default is then `fieldworks-mqtt-mcp`, which clashes if two instances use it on one broker.

After a dropped connection the first retry is immediate, then the waits grow to 5 seconds. If connections keep dropping soon after they start, the log and `get_server_info`'s `last_error` say that another client may be using the ID.

## Retained values and quality

A broker keeps the last retained message on a topic and sends it to every new subscriber, however old it is. MQTT 3.1.1 doesn't say when it was published. So a value the adapter has only from a retained message is reported as `uncertain` with `stale: true`, not `good`. A live message has `stale: false`:

- `read_tag` waits up to 3 seconds for the publisher after a retained message arrives, then returns the retained value as `uncertain` and stale. A live message is returned at once.
- `scan` reports a topic as `uncertain`, with `stale: true` and `retain: true`, if nothing was published to it during the scan.

A quality of `uncertain` or `bad` in a JSON payload is never raised. A payload's own `timestamp` is passed on; without one, `timestamp` is the time the adapter received the message, which says nothing about a retained value's age.

A gateway that republishes an old value sends it as a new message, so the adapter takes it as live. To prevent that, the gateway can put `"stale": true` in its JSON payload. A payload's `"stale": false` changes nothing.

A device that publishes only on change, or less often than every 3 seconds, can read `uncertain` and stale while healthy.

## Optional topology.yaml

Place a `topology.yaml` next to the binary (or one directory up) to enable rich tag metadata and write-permission enforcement. Without it, `discover_tags` falls back to the live scan cache and all writes are denied.

```yaml
tags:
  - tag_id: "factory/pump01/flow_rate"
    name: "Pump 01 Flow Rate"
    description: "Inlet pump volumetric flow"
    units: "m3/h"
    data_type: "float"
    writable: false
    process_area: "raw_water"
    equipment_id: "pump_01"
    normal_range:
      min: 0.0
      max: 500.0

write_permissions:
  "factory/pump01/speed_setpoint":
    min: 0.0
    max: 60.0
    units: "Hz"
```

## Write audit log

Every write that leaves the adapter appends a JSON line to `write_audit.jsonl` in the working directory:

```json
{"timestamp":"2026-06-09T17:50:00.000Z","tag_id":"factory/pump01/speed_setpoint","value":45.0,"units":"Hz","operator_id":"ops-team","reason":"demand response adjustment","outcome":"acknowledged"}
```

`write_tag` waits up to 5 seconds for the broker to acknowledge the message:

| What happened | `write_tag` returns | `outcome` in the log |
|---|---|---|
| The broker acknowledged it | the confirmation | `acknowledged` |
| The connection was already down | `CONNECTION_ERROR`, "nothing was sent" | no entry |
| The connection dropped first | `CONNECTION_ERROR`, "may or may not have been written" | `unknown` |
| No acknowledgement in 5 seconds | `TIMEOUT`, "may or may not have been written" | `unknown` |

After an `unknown` outcome, read the tag before writing again. The adapter never resends a write after a reconnect.

An acknowledgement means the broker has the message. It doesn't mean the equipment acted on it, and an MQTT 3.1.1 broker may acknowledge a publish that its access rules then discard.

Entries without an `outcome` were written before this field existed. They mean only that the write was queued.

## Testing

The unit tests require no broker:

```bash
cargo test -p mqtt-mcp
```

Integration tests against a live broker are gated behind an env var:

```bash
MQTT_TEST_HOST=localhost cargo test -p mqtt-mcp
```

## Related

- [fieldworks-adapters](https://github.com/fieldworks-build/fieldworks-adapters) — workspace source and the full adapter conformance spec
- [fieldworks-adapter-core](https://crates.io/crates/fieldworks-adapter-core) — shared types this crate is built on

## License

Apache-2.0

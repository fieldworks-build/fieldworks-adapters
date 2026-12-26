# fieldworks-adapters

Rust workspace: the FieldWorks Protocol Adapter Layer. Each crate is an MCP server exposing a **nine-tool surface** so AI agents get uniform, structured access to industrial process data regardless of underlying protocol.

This is a framework component — no waterworks-specific imports, no hardcoded plant topology. Plant-agnostic by design.

## How work flows here

1. **Intent** is a GitHub issue: problem, outcome, constraints, open questions. Assignee = in progress; a merged PR with `Closes #N` = done.
2. **Plan** before code. Features use the `plan-change` skill, which writes `docs/plans/gh-<n>-<slug>.md`; bugs use `fix-bug` (failing test first, then tests locked).
3. **Build** against the plan. If the work departs from it, update the plan file in the same commit.
4. **Verify**: `scripts/verify.sh` must end with `VERIFY OK`. Paste the output before calling anything done.
5. **Review** against `REVIEW.md` before merge.
6. **Parallel work**: one issue per git worktree (`claude --worktree gh-<n>`), and only when the plans touch different files. Assign each issue before starting.

**Contract changes cross repos.** The tool surface, VQT envelope and error codes are defined in fieldworks-spec Part I and checked by fieldworks-core's `fieldworks test-adapter`. A change to any of them needs linked issues in those repos; each repo's plan covers its own part.

The skills and hooks come from the `dev-workflow` plugin, which `.claude/settings.json` enables. Install it once per machine: `claude plugin marketplace add smslavin/dev-workflow`, then `claude plugin install dev-workflow@dev-workflow`. Its hooks read `.claude/workflow.json`: rustfmt runs on every edited `.rs`, and `target/` is never edited. Unit tests live in a sibling file (`connection.rs` declares `#[cfg(test)] mod tests;`, the body is `connection/tests.rs`; a `lib.rs` uses `src/tests.rs`), and those files can't be edited while `.claude/state/tests-locked` exists. Put new tests there, never inline.

## Building

```bash
# Build everything
cargo build

# Build one adapter
cargo build -p mqtt-mcp
cargo build -p opcua-mcp
```

Requires **Rust 1.75+** (stable async fn in traits).

## Testing

```bash
# CI's unit job: cargo fmt --check, clippy -D warnings, cargo test, cargo audit
scripts/verify.sh

# Unit tests alone — no infrastructure required
cargo test --workspace

# Integration tests — need a live broker
MQTT_TEST_HOST=localhost cargo test -p mqtt-mcp
OPCUA_TEST_HOST=opc.tcp://localhost:4840 cargo test -p opcua-mcp
```

`modbus-mcp` and `opcua-mcp` have no Rust-level integration test — their connection-dependent behavior is exercised via the `fieldworks test-adapter` CLI against the fixture simulators in `modbus-mcp/sim/` and `opcua-mcp/sim/` (`python <adapter>/sim/simulator.py --port <port>`). CI wires both the same way it does mqtt-mcp's live Mosquitto broker. opcua-mcp's simulator must be reached via `127.0.0.1`, not `localhost` — `async-opcua`'s TCP transport doesn't fall back past the first DNS-resolved address, and `localhost` resolves to `::1` first on Linux.

CI runs the unit job (what `scripts/verify.sh` runs) and the conformance job on every push and PR. verify.sh doesn't run conformance: a change to a tool's surface, annotations or error mapping runs `fieldworks test-adapter` against the matching simulator before its PR, as in `.github/workflows/test.yml`. `cargo audit` fails on advisories published after the last green run, so a red audit on an unrelated PR usually means `cargo update -p <crate>`.

## Workspace layout

| Crate | Status |
|---|---|
| `fieldworks-adapter-core` | Complete — shared types, VQT envelope, `FieldworksAdapter` trait |
| `mqtt-mcp` | Complete — MQTT v3.1.1/v5.0, 60 unit tests |
| `opcua-mcp` | Complete — OPC-UA via async-opcua 0.18, 75 unit tests. `sim/` has a fixture asyncua server for local/CI testing |
| `modbus-mcp` | Complete — Modbus TCP via tokio-modbus 0.17, 57 unit tests. `sim/` has a fixture pymodbus simulator for local/CI testing |
| `dnp3-mcp` | Stub — deferred, no viable OSS Rust DNP3 crate exists (see fieldworks-adapters#6) |
| `ethernetip-mcp` | Stub |
| `aveva-mcp` | Stub |

## The nine required tools

Every conformant adapter exposes exactly these. The two protocol-specific slots are `scan`/`browse` and `get_topic_tree`/`get_node_tree`.

Each tool also declares MCP annotations (`#[tool(..., annotations(...))]`), all with `open_world_hint = true`. Clients and mcp-aggregator's `AGGREGATOR_READ_ONLY` gate on them: under MCP defaults an unannotated tool may be destructive. `write_tag` leaves `idempotent_hint` unset — an MQTT write is a QoS 1 publish, which isn't a no-op when repeated. `fieldworks test-adapter` checks the read-only/destructive hints (fieldworks-adapters#15).

| Tool | Annotations | Notes |
|---|---|---|
| `connect` | non-destructive, idempotent | Establish connection |
| `disconnect` | non-destructive, idempotent | Clean close |
| `discover_tags` | read-only | Metadata from topology.yaml or scan cache |
| `scan` / `browse` † | read-only | Protocol-native address-space exploration |
| `get_topic_tree` / `get_node_tree` † | read-only | Full address-space dump for topology onboarding |
| `read_tag` | read-only | Current value with VQT envelope |
| `read_tag_history` | read-only | Historian data; return `HISTORY_UNAVAILABLE` if unsupported |
| `write_tag` | **destructive** | Setpoint write with operator attribution + audit log |
| `get_server_info` | read-only | Metadata, connection state, capability list |

## VQT envelope

All data reads return this shape. Never return raw values without it.

```json
{
  "tag_id": "factory/pump01/flow_rate",
  "value": 312.7,
  "quality": "good",
  "timestamp": "2026-06-09T17:50:00.000Z",
  "units": "m3/h"
}
```

- Quality: `good` | `uncertain` | `bad`
- `stale` (optional boolean): `true` for an old value, `false` for one known to be current, left out when the adapter can't tell. Never guess `false`. Never `true` with `good`: use `Vqt::mark_stale()`
- Timestamps: always UTC ISO 8601, millisecond precision
- Units: engineering units string, empty string if unitless

## Error codes

Seven error codes defined in `fieldworks-adapter-core`. Never return raw protocol errors — always map to one of the seven. See `AdapterError` in `fieldworks-adapter-core/src/lib.rs`.

## Conformance checklist

An adapter is conformant when it:
1. Exposes all nine required tools
2. Returns VQT envelopes from all data reads
3. Returns one of the seven `ErrorCode` values on failure
4. Returns `HISTORY_UNAVAILABLE` from `read_tag_history` if protocol doesn't support it
5. Appends to `write_audit.jsonl` on every successful write and on every write whose outcome is unknown
6. Lists supported tools in `capabilities` field of `get_server_info`

## topology.yaml (optional, per adapter)

Place next to binary or one directory up. Enables rich tag metadata and write-permission enforcement. Without it, `discover_tags` falls back to scan cache and all writes are denied.

```yaml
tags:
  - tag_id: "factory/pump01/flow_rate"
    name: "Pump 01 Flow Rate"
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

## Adding a stub adapter

Pattern from existing stubs (`modbus-mcp`, `dnp3-mcp`, etc.):
1. Add crate to `Cargo.toml` workspace `members`
2. `Cargo.toml` dependency: `fieldworks-adapter-core = { path = "../fieldworks-adapter-core" }`
3. `src/main.rs`: implement `FieldworksAdapter` trait, return `NOT_IMPLEMENTED` or `DISCONNECTED` from all tools until real implementation lands
4. Keep it compiling — a stub that doesn't build breaks `cargo test --workspace`

## Key decisions — don't relitigate

- **Nine tools, not more**: the tool surface is fixed by the conformance spec. Protocol-specific tools fill the two reserved slots; anything else is out of spec.
- **VQT everywhere**: every data read returns a VQT. No raw value returns, no protocol-specific response shapes.
- **Error code mapping**: raw protocol errors (MQTT disconnect, OPC-UA status codes) are always mapped to the seven framework error codes before returning. Callers never see protocol internals.
- **Write audit log is mandatory**: `write_audit.jsonl` append on every successful write, and on every write whose outcome is unknown, is part of conformance, not optional.
- **No waterworks imports**: this crate is plant-agnostic. Any waterworks-specific behavior lives in waterworks-ai, not here.
- **Stubs must compile**: implement `FieldworksAdapter` returning stubs rather than leaving `todo!()` panics that break the workspace build.

## Architecture notes — reviewed and accepted

**`FieldworksAdapter` trait is a specification document, not compiler enforcement.** The trait in `fieldworks-adapter-core` defines the nine-tool surface but no adapter `impl`s it. The rmcp macro system (`#[tool_router]`, `#[tool]`) generates tool dispatch through its own machinery and doesn't compose with a hand-written trait impl at the same level. Conformance is enforced by convention and code review. Don't add `impl FieldworksAdapter for MqttServer` blocks — they'd be dead code.

**`thiserror` is absent by design.** `AdapterError` is a hand-rolled struct. Adding `thiserror` would only replace boilerplate with different boilerplate — nothing propagates errors with `?` from external crates into `AdapterError`, so the derive benefit doesn't apply here.

**`unwrap()` calls in production code are all provably infallible.** Three patterns exist:
- `serde_json::to_value(&T).unwrap()` — on our own `Serialize` types; cannot fail
- `Mutex::lock().unwrap()` / `RwLock::write().unwrap()` — standard Rust practice; poisoning only occurs on thread panic
- `guard.as_ref().unwrap()` after an explicit `is_none()` early return — proven `Some` by control flow

Don't flag these as bugs or suggest replacing them with `expect()` or `?` propagation.

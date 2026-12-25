# Plan: Say when a reading is old with an optional `stale` field

Issue: #35 · Status: done · Accepted: 2026-12-25

## Intent
`uncertain` covers both an old value and a live, doubtful one. Adapters report the optional
`stale` field that Part I now defines (fieldworks-spec#33, merged), so an agent can tell a
stopped signal from a fault in progress.

## What reading the code found
- **Adding a field to `Vqt` breaks released adapters unless core goes to 2.0.0.** mqtt-mcp and
  opcua-mcp 1.0.8 build `Vqt` directly and require core `^1.0`. `cargo install` ignores their
  lock file, so it would pick a core 1.1.0 and fail to compile. That would hit every 1.0.8
  install, including those made between publishing core and publishing the adapters.
- **OPC-UA sometimes knows.** Two status codes say the value is a last known one, and two say it
  is a live value at or past a limit. The adapter already asks for a fresh read (max age 0), but
  the server only has to try.
- **mqtt-mcp's retained and cached values already pass through one function**,
  `possibly_stale()`.

## Decisions (the issue's open questions)
- **Versions:** fieldworks-adapter-core 2.0.0, mqtt-mcp and opcua-mcp 1.1.0. The binaries only
  add a field to their output.
- **`Vqt` becomes `#[non_exhaustive]` with `Vqt::new()`**, so the next optional field isn't
  another major version.
- **When each adapter sets `stale`:**

  | Adapter | `true` | `false` | omitted |
  |---|---|---|---|
  | mqtt-mcp | retained or cached value | live message | never |
  | opcua-mcp | `UncertainLastUsableValue`, `UncertainNoCommunicationLastUsableValue` | `UncertainSensorNotAccurate`, `UncertainEngineeringUnitsExceeded` | every other status |
  | modbus-mcp | never | every read | never |

- **A publisher can say its own value is old.** A JSON payload already carries its own quality
  and timestamp, so mqtt-mcp also accepts `"stale": true` on a live message. A payload's
  `"stale": false` never overrides a retained or cached value.
- **History values omit the field.** They are past values, so "current" doesn't apply.

## Files that change
- `fieldworks-adapter-core/src/lib.rs`: `stale: Option<bool>`, skipped when `None` and defaulting
  to `None` when read. `Vqt::new()` takes the five required fields. `Vqt::mark_stale()` sets
  `true` and lowers good to uncertain, so the pair `good` + `true` can't come from it.
- `mqtt-mcp/src/connection.rs`: `parse_mqtt_payload()` reads `stale`; `to_vqt()` sets it;
  `possibly_stale()` is replaced by `mark_stale()`.
- `mqtt-mcp/src/server.rs`: `scan_entry()` adds `stale` and keeps `retain`; the cache fallback
  uses `mark_stale()`; the `scan` and `read_tag` descriptions name the field.
- `opcua-mcp/src/connection.rs`: `stale_from_status()`, comparing the code without its
  information bits. `opcua-mcp/src/server.rs`: `read_tag` applies it; history doesn't.
- `modbus-mcp/src/server.rs`: `read_tag` sets `false`.
- `Cargo.toml` of mqtt-mcp, opcua-mcp and modbus-mcp: core requirement `2.0`. Core's own version
  goes to 2.0.0 here, because the workspace doesn't resolve otherwise. The adapters' versions
  wait for the release PR.
- Sibling `tests.rs` files, the READMEs, and `CLAUDE.md` (VQT section, test counts).

## Other repos
- fieldworks-spec: done (#33). It ships in v0.8.
- fieldworks-core#58: reads the field. Its conformance suite accepts extra keys today.
- waterworks-ai: none. It reads `retain`, which stays.

## Order of work
1. Core type and tests. `scripts/verify.sh` after each step.
2. mqtt-mcp, then opcua-mcp, then modbus-mcp, each with tests.
3. READMEs and `CLAUDE.md`.
4. Conformance against all three simulators, run in parallel, and the live MQTT check below.
5. Review against `REVIEW.md`, then a draft PR with `Closes #35`.

## Risks
- **A gateway republishes an old value as a live message.** The adapter would say `false`. The
  payload's own `"stale": true` is the way for the gateway to prevent that, and the README says so.
- **Client code that rejects unknown keys.** The field is optional in the spec, and
  fieldworks-core and waterworks-ai both ignore extra keys. Checked again in step 4.
- **A major version of core looks alarming.** Only our own adapters depend on it on crates.io.
  The release notes will say that no tool output was removed.

## Rejected alternatives
- **Core 1.1.0**: breaks installs of 1.0.8, as above.
- **Add `stale` to the JSON in each adapter and leave `Vqt` alone**: avoids the major version, but
  the shared type would no longer match the spec, and each adapter could spell it differently.
- **Set `false` for every good OPC-UA reading**: the server may answer from its own cache. Good
  already counts as live in Part III, so an agent loses nothing.
- **Drop `retain`**: waterworks-ai reads it.

## Proof
- `scripts/verify.sh` ends with `VERIFY OK`.
- Unit tests: a VQT without `stale` serializes to exactly the five keys; each cell of the table
  above; a payload's `stale: false` doesn't override a retained value; no path gives `good` with
  `true`; history values omit the field.
- `fieldworks test-adapter` passes for all three adapters.
- On a live Mosquitto broker: `read_tag` and `scan` give `true` for a retained topic, and `false`
  once its publisher starts.
- mqtt-mcp 1.0.8 still installs from crates.io after core 2.0.0 is out (checked at release).

## Changes during build
- modbus-mcp's `scan` entries carry values, so they get `stale: false` too. The table's "every
  read" covers them, but the file list named only `read_tag`.
- Core's `ScanEntry` gets the field, to match the spec. No adapter builds that type.
- `Vqt::mark_live()` added beside `mark_stale()`, so adapters don't set the field by hand.

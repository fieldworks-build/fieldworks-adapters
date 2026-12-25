# Plan: Move unit tests into sibling files

Issue: #24 · Status: done · Accepted: 2026-12-25

## Intent
Unit tests share a file with the code they test, so the `fix-bug` test lock (a path
match) can't protect them. Move each test module to its own file and list those paths
in `.claude/workflow.json`, so the hook enforces the lock.

## Decisions (the issue's open questions)
- **`lib.rs`**: `mod tests;` in a crate root resolves to `src/tests.rs`. No `#[path]` needed.
- **`server.rs`**: move these too. All seven modules move, so the lock has no exceptions
  to remember.

## Files that change
- `fieldworks-adapter-core/src/lib.rs` → `src/tests.rs` (new)
- `{modbus,mqtt,opcua}-mcp/src/connection.rs` → `src/connection/tests.rs` (new)
- `{modbus,mqtt,opcua}-mcp/src/server.rs` → `src/server/tests.rs` (new)
- In each source file the block becomes `#[cfg(test)]` + `mod tests;`.
- `.claude/workflow.json`: `"tests": ["*/src/tests.rs", "*/src/*/tests.rs"]`
- `CLAUDE.md`: the "How work flows here" sentence about a manual diff check now says the
  hook locks these paths.

## Other repos
none

## Order of work
1. Save the sorted `cargo test --workspace -- --list` output as the baseline.
2. Move the seven modules by script: take the body, remove one indent level, run rustfmt.
3. Compare the test list with the baseline.
4. Update `workflow.json` and `CLAUDE.md`, then try the lock.
5. `scripts/verify.sh`, then review against `REVIEW.md`.

## Risks
- **A test changes during the move.** Removing an indent level lets rustfmt rejoin wrapped
  lines, so the diff isn't purely whitespace. Guard: compare old and new bodies with all
  whitespace and trailing commas removed.
- **Removing indentation alters a multi-line string.** `mqtt-mcp/src/connection.rs` has raw
  strings in its tests. Guard: compare string literals exactly, before and after.
- **Published crates gain files.** The test files ship in the crate, as the inline tests
  already do. No release is needed.

## Rejected alternatives
- **Move only the three `connection.rs` files**: leaves four modules needing the manual check.
- **A crate-level `tests/` directory**: those are integration tests and can't reach private items.

## Proof
- Test names are identical to the baseline; counts stay 10 / 46 / 26 / 33.
- The two comparisons under Risks show no difference.
- With `.claude/state/tests-locked` present, the hook refuses an edit to
  `mqtt-mcp/src/connection/tests.rs` and allows one to `connection.rs`.
- `scripts/verify.sh` ends with `VERIFY OK`.

## Changes during build

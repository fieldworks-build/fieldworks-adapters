# Review instructions

Use for every change before merge (`/code-review`, or any review pass). Tag each
finding with its pass.

## Passes

- **Bugs**: logic errors, broken edge cases, connection state across
  connect/disconnect/reconnect, async races in the protocol clients.
- **Conformance**: the checklist in CLAUDE.md. Exactly nine tools; a VQT envelope on
  every data read; failures mapped to one of the seven error codes, never a raw
  protocol error; `HISTORY_UNAVAILABLE` where history is unsupported; tool annotations
  as in the table (`write_tag` destructive, reads read-only); `capabilities` lists the
  tools.
- **Write safety**: `write_tag` refuses every write without a topology, refuses a tag
  not marked writable, refuses an out-of-range value with `INVALID_VALUE`, and appends
  to `write_audit.jsonl` on every successful write and every write whose outcome is unknown.
- **Plan compliance**: the diff matches `docs/plans/gh-<n>-*.md` for the issue the PR
  closes: files, order, proof. Unplanned files changed, or "Proof" items not
  demonstrated, are Important.
- **Boundaries**: plant-specific behavior in a crate; a stub that no longer compiles;
  a crate version bump missing from a release that changes it (publish order:
  fieldworks-adapter-core first).

## What Important means

Important: would break conformance, let a write through that should be refused, skip
the write audit, or contradict the accepted plan. Everything else, including style and
naming, is a Nit.

## Cap the nits

At most five nits; summarize the rest as a count.

## Do not report

Anything listed under "Architecture notes — reviewed and accepted" in CLAUDE.md (the
infallible `unwrap()`s, no `thiserror`, no `impl FieldworksAdapter`), stubs returning
`NOT_IMPLEMENTED`, `Cargo.lock`, and anything cargo fmt, clippy or cargo audit already
enforce in CI.

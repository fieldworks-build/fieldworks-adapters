#!/usr/bin/env bash
# PreToolUse guard for Edit/Write/MultiEdit/NotebookEdit, driven by
# .claude/workflow.json:
#   "protected": [{"path": "<glob>", "reason": "..."}]  never edited
#   "tests":     ["<glob>", ...]  frozen while .claude/state/tests-locked exists
# Globs match the path relative to the repo root; * also matches /.
# Exit 2 blocks the edit; stderr is shown to Claude as the reason.
set -euo pipefail

input=$(cat)
file=$(jq -r '.tool_input.file_path // .tool_input.notebook_path // empty' <<<"$input")
[ -z "$file" ] && exit 0

root="${CLAUDE_PROJECT_DIR:-$(pwd)}"
config="$root/.claude/workflow.json"
[ -f "$config" ] || exit 0
rel="${file#"$root"/}"

block() { echo "BLOCKED: $rel: $1" >&2; exit 2; }

while IFS=$'\t' read -r pattern reason; do
  [ -n "$pattern" ] || continue
  # shellcheck disable=SC2254  # unquoted on purpose: the pattern is a glob
  case "$rel" in $pattern) block "$reason" ;; esac
done < <(jq -r '.protected[]? | [.path, .reason] | @tsv' "$config")

# Test lock: the fix-bug skill sets it after committing the failing test, so the
# fix cannot weaken the test that proves it.
lock="$root/.claude/state/tests-locked"
if [ -f "$lock" ]; then
  while IFS= read -r pattern; do
    [ -n "$pattern" ] || continue
    # shellcheck disable=SC2254
    case "$rel" in $pattern)
      block "tests are locked for a bug fix ($(head -n 1 "$lock")). Fix the code, not the test. If the test itself is wrong, stop and tell the user; they can run 'rm .claude/state/tests-locked'." ;;
    esac
  done < <(jq -r '.tests[]?' "$config")
fi

exit 0

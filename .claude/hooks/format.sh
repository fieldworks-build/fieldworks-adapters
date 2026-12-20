#!/usr/bin/env bash
# PostToolUse: format the edited file with the command .claude/workflow.json
# maps to its extension, e.g. "format": {"py": ".venv/bin/black -q"}.
# The command runs from the repo root with the file path appended. A missing
# formatter is skipped; formatting never blocks an edit (verify.sh checks it).
set -uo pipefail

input=$(cat)
file=$(jq -r '.tool_input.file_path // empty' <<<"$input")
[ -n "$file" ] && [ -f "$file" ] || exit 0

root="${CLAUDE_PROJECT_DIR:-$(pwd)}"
config="$root/.claude/workflow.json"
[ -f "$config" ] || exit 0
case "$file" in "$root"/*) ;; *) exit 0 ;; esac

cmd=$(jq -r --arg ext "${file##*.}" '.format[$ext] // empty' "$config")
[ -n "$cmd" ] || exit 0

cd "$root" || exit 0
read -ra argv <<<"$cmd"
command -v "${argv[0]}" >/dev/null 2>&1 || exit 0
"${argv[@]}" "$file" >/dev/null 2>&1
exit 0

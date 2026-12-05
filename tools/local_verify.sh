#!/bin/bash
# Docker-free check of one task: tools/local_verify.sh <task> <naive|oracle> [extra verify.py args]
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"; task="$root/tasks/$1"; mode="$2"; shift 2
tmp="$(mktemp -d)"; cp -R "$task/environment/app/." "$tmp/"
if [ "$mode" = oracle ]; then for f in "$task"/solution/*; do [ "$(basename "$f")" = solve.sh ] || cp -R "$f" "$tmp/"; done; fi
extra=()
if [ -f "$task/tests/hooks.py" ]; then extra+=(--hooks "$task/tests/hooks.py"); fi
python3 "$root/harness/verify.py" --config "$task/tests/task_config.json" --app-dir "$tmp" "${extra[@]}" "$@"

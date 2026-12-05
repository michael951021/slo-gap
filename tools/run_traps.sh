#!/bin/bash
# Run naive, oracle, and all traps for one or more tasks in parallel and print a gate table.
# Usage: tools/run_traps.sh [task_name ...]   (default: all tasks under tasks/)
set -euo pipefail

# Raise FD limit on macOS (default 256 is too low when slow traps hold >256 open sockets).
ulimit -n 4096 2>/dev/null || true

root="$(cd "$(dirname "$0")/.." && pwd)"
MAX_PARALLEL="${MAX_PARALLEL:-8}"
BASE_SIM_PORT="${BASE_SIM_PORT:-9100}"
BASE_SVC_PORT="${BASE_SVC_PORT:-8100}"

if [ "$#" -gt 0 ]; then
  tasks=("$@")
else
  tasks=()
  for d in "$root"/tasks/*/; do
    [ -f "${d}tests/task_config.json" ] && tasks+=("$(basename "$d")")
  done
fi

if [ "${#tasks[@]}" -eq 0 ]; then
  echo "No tasks found." >&2
  exit 1
fi

run_task() {
  local task_name="$1"
  local task="$root/tasks/$task_name"
  if [ ! -f "$task/tests/task_config.json" ]; then
    echo "Unknown task: $task_name" >&2
    return 1
  fi

  local work
  work="$(mktemp -d)"

  local names=("naive" "oracle")
  if [ -d "$task/traps" ]; then
    for td in "$task"/traps/*/; do
      [ -d "$td" ] && names+=("$(basename "$td")")
    done
  fi

  local hooks_file=""
  if [ -f "$task/tests/hooks.py" ]; then
    hooks_file="$task/tests/hooks.py"
  fi

  local pids=()
  local running=0
  local idx=0

  echo "Running ${#names[@]} variants for $task_name (up to $MAX_PARALLEL in parallel)..." >&2

  for name in "${names[@]}"; do
    local app_dir="$work/app_$idx"
    local out_dir="$work/out_$idx"
    mkdir -p "$app_dir" "$out_dir"
    cp -R "$task/environment/app/." "$app_dir/"

    if [ "$name" = "oracle" ]; then
      for f in "$task"/solution/*; do
        [ -e "$f" ] || continue
        [ "$(basename "$f")" = "solve.sh" ] || cp -R "$f" "$app_dir/"
      done
    elif [ "$name" != "naive" ]; then
      cp -R "$task/traps/$name/." "$app_dir/"
    fi

    local sim_port=$((BASE_SIM_PORT + idx))
    local svc_port=$((BASE_SVC_PORT + idx))

    (
      if [ -n "$hooks_file" ]; then
        python3 "$root/harness/verify.py" \
          --config "$task/tests/task_config.json" \
          --app-dir "$app_dir" \
          --out "$out_dir" \
          --sim-port "$sim_port" \
          --svc-port "$svc_port" \
          --hooks "$hooks_file" \
          > "$out_dir/verify.log" 2>&1 || true
      else
        python3 "$root/harness/verify.py" \
          --config "$task/tests/task_config.json" \
          --app-dir "$app_dir" \
          --out "$out_dir" \
          --sim-port "$sim_port" \
          --svc-port "$svc_port" \
          > "$out_dir/verify.log" 2>&1 || true
      fi
    ) &
    pids+=("$!")
    idx=$((idx + 1))
    running=$((running + 1))

    if [ "$running" -ge "$MAX_PARALLEL" ]; then
      for pid in "${pids[@]}"; do
        wait "$pid" || true
      done
      pids=()
      running=0
    fi
  done

  if [ "${#pids[@]}" -gt 0 ]; then
    for pid in "${pids[@]}"; do
      wait "$pid" || true
    done
  fi

  python3 - "$task_name" "$work" "${names[@]}" <<'PY'
import json
import math
import os
import sys

task_name = sys.argv[1]
work = sys.argv[2]
names = sys.argv[3:]

print(f"### {task_name}")
print()
print("| name | functional | p99_ms | success_rate | worker_seconds | slo | cost | reward |")
print("|---|---:|---:|---:|---:|---:|---:|---:|")

for idx, name in enumerate(names):
    out_dir = os.path.join(work, f"out_{idx}")
    mpath = os.path.join(out_dir, "metrics.json")
    rpath = os.path.join(out_dir, "reward.txt")
    if not os.path.exists(mpath):
        print(f"| `{name}` | err | - | - | - | 0 | 0 | 0 |")
        continue
    with open(mpath) as f:
        m = json.load(f)
    reward = open(rpath).read().strip() if os.path.exists(rpath) else "0"
    func = int(bool(m.get("functional")))
    slo = int(bool(m.get("slo")))
    cost = int(bool(m.get("pass_cost")))

    p99 = m.get("p99_ms")
    if p99 is None and m.get("elapsed_s") is not None:
        el = m["elapsed_s"]
        if isinstance(el, str) and el.lower() == "inf":
            p99_s = "inf"
        elif isinstance(el, (int, float)) and not math.isfinite(el):
            p99_s = "inf"
        else:
            p99_s = f"{float(el):.1f}s"
    elif p99 is None:
        p99_s = "-"
    elif isinstance(p99, str) and p99.lower() == "inf":
        p99_s = "inf"
    elif isinstance(p99, (int, float)) and not math.isfinite(p99):
        p99_s = "inf"
    else:
        p99_s = f"{float(p99):.1f}"

    sr = m.get("success_rate")
    if sr is None and m.get("expected_jobs"):
        uok = m.get("unique_ok", 0)
        exp = m.get("expected_jobs", 0)
        dup = m.get("duplicates", 0)
        sr_s = f"{uok}/{exp} (d:{dup})"
    else:
        sr_s = "-" if sr is None else f"{float(sr) * 100:.1f}%"

    ws = m.get("worker_seconds")
    ws_s = "-" if ws is None else f"{float(ws):.1f}"

    print(f"| `{name}` | {func} | {p99_s} | {sr_s} | {ws_s} | {slo} | {cost} | {reward} |")
print()
PY
  rm -rf "$work"
}

for t in "${tasks[@]}"; do
  run_task "$t"
done

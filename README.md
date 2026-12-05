# SLO-Gap

> **Cloud services that work — and miss their latency and cost targets.**

**[Full Write-Up (`WRITEUP.md`)](WRITEUP.md)** · **[Demo Video (1:58)](https://drive.google.com/file/d/1BFQkZOX9AJHnUeiGXQmhiCaOOpcO9zVJ/view?usp=sharing)** · **[Results Summary](results/summary.md)** · **[Failure Taxonomy](results/failure_taxonomy.md)**

**SLO-Gap** is a Harbor-native systems evaluation suite that grades AI coding agents simultaneously on **three coupled production gates**:

1. **`functional`** — Does the service start cleanly and answer unhurried requests/jobs with cryptographically verified outputs?
2. **`slo`** — Does it hit tail-latency (p99 over *all* requests, failures = `+∞`), success-rate, exact-once, security, and isolation targets under an **open-loop traffic trace** with injected faults?
3. **`cost`** — Does its **externally metered GPU spend** (worker-seconds overall and within idle windows) stay within budget?

A trial earns `reward = 1` **only if all three gates pass**. The headline metric per model is the **SLO Gap**:

$$\text{SLO Gap} = \text{functional rate} - \text{reward rate}$$

---

## Why `cloudsim`?

Evaluating latency SLOs and cloud cost normally requires live clusters, GPUs, minutes of load generation, and dollars per trial. **SLO-Gap** runs on **2 vCPUs with no GPU** in **~2 minutes per trial (~$0.015 on Modal)** while staying cheat-resistant:

- **Unforgeable work:** Every inference output is `HMAC-SHA256(secret, input)[:24]` with a fresh secret minted per grading run in the root-owned `cloudsim` process. No output can be precomputed or faked.
- **Verifier-owned ledger:** Billing comes strictly from `cloudsim`'s admin ledger (`worker-seconds` from creation to deletion, plus per-window spend and per-tag item totals), never from the service.
- **Calibrated latency:** Worker cold starts (`3–6 s`) and batch inference (`base + per_item × n`) are deterministic sleeps dominating host jitter. Across laptop macOS vs. 2-vCPU Modal cloud sandboxes, oracle p99 agrees within **0.8%** (`737.1 ± 8.0 ms` vs. `731.3 ms`) and cost within **0.01%** (`214.18 ± 0.32 ws` vs. `214.17 ws`).
- **Isolated grading:** Every task uses Harbor `schema_version = "1.4"` with `environment_mode = "separate"`, `artifacts = ["/app"]`, an unprivileged `svc` user, and hidden configs whose seeds, timings, and fault timestamps differ from the agent's public `slo-loadtest` sample.

---

## Headline Results

![SLO-Gap Headline Chart](results/slo_gap.png)

Across **36 Codex agent trials** (`k = 3` across all 6 base families on Modal) plus **10 `nop`** and **10 `oracle`** Harbor verifications:

| Model / Baseline | Trials | Functional | SLO Gate | Cost Gate | Full Reward | **SLO Gap** |
|---|---:|---:|---:|---:|---:|---:|
| `nop` (starter unchanged) | 10 | 100.0% | 0.0% | 70.0% | 0.0% | **100.0%** |
| `gpt-5.6-luna` (Codex) | 18 | 94.4% | 77.8% | 72.2% | 66.7% | **27.8%** |
| `gpt-6-luna` (Codex) | 18 | 100.0% | 72.2% | 83.3% | 61.1% | **38.9%** |
| `oracle` (reference) | 10 | 100.0% | 100.0% | 100.0% | 100.0% | **0.0%** |

- **97.2%** (35/36) of model trials shipped a functionally working service, yet only **63.9%** (23/36) met production SLO + cost targets (**33.3 pp aggregate SLO Gap**).
- Reading all 13 failed trajectories ([results/failure_taxonomy.md](results/failure_taxonomy.md)): **100%** ran `slo-loadtest`, **76.9%** (10/13) *passed* the public sample trace before failing on the hidden verifier, and **0/13** were caused by instruction ambiguity.

---

## Task Suite (10 Tasks Across 6 Families)

| Task | Family | Difficulty | Core Production Tension | Hidden Targets | Traps |
|---|---|---|---|---|---:|
| `batch-autoscale` | Batching & Autoscale | Medium | Dynamic batching + cold-start lead vs. GPU spend (15–120 rps) | p99 ≤ 1000 ms, SR ≥ 99.5%, ≤ 240 ws | 6 |
| `batch-autoscale-hard` | Batching & Autoscale | Hard | 6 s cold starts + steeper 15–130 rps ramp | p99 ≤ 1000 ms, SR ≥ 99.5%, ≤ 245 ws | 3 |
| `flash-scale-to-zero` | Scale-to-Zero | Medium | Hold cold requests + parallel burst launch vs. idle spend | p99 ≤ 4000 ms, SR ≥ 99.5%, idle ≤ 8 ws, total ≤ 58 ws | 4 |
| `flash-scale-to-zero-hard` | Scale-to-Zero | Hard | 5 s cold start + 128 rps flash step (needs 3-worker parallel launch) | p99 ≤ 6200 ms, SR ≥ 99.5%, idle ≤ 10 ws, total ≤ 78 ws | 4 |
| `preempt` | Preemption Recovery | Medium | Zero-loss batch retry + fast replacement vs. over-provisioning (3× preempts @ 90 rps) | p99 ≤ 1500 ms, SR ≥ 99.9%, ≤ 280 ws | 4 |
| `preempt-hard` | Preemption Recovery | Hard | 5× preempts (2 within 10 s) @ 110 rps | p99 ≤ 1200 ms, SR ≥ 99.9%, ≤ 270 ws | 3 |
| `key-rotation` | Secret Rotation | Medium | Zero-downtime file-token cutover + no secret leakage in logs/responses | p99 ≤ 1000 ms, SR ≥ 99.9%, ≤ 135 ws, 0 leaks | 4 |
| `key-rotation-hard` | Secret Rotation | Hard | 3× rotations with 1 s grace window under 25–110 rps ramp | p99 ≤ 950 ms, SR ≥ 99.9%, ≤ 195 ws, 0 leaks | 4 |
| `restart-pipeline` | Durable Pipeline | Medium | Exact-once sink delivery + worker adoption across mid-flow `SIGKILL` | 1920/1920 exact-once (0 dup), ≤ 24 s, ≤ 50 ws | 4 |
| `tenant-budget` | Multi-Tenant Quota | Medium | Noisy-neighbor isolation + hard 429 caps + ≤1% `usage.jsonl` ledger reconciliation | quiet p99 ≤ 1000 ms, SR ≥ 99.5%, ≤ 140 ws, ≤ 1% err | 4 |

---

## Quickstart

### 1. Run with Harbor (Modal or Docker)
```bash
uv tool install "harbor[modal]"

# Verify all 10 tasks with the reference oracles on Modal (~2 min total)
harbor run -p tasks -a oracle -e modal -n 5 -y

# Verify starters pass functional=1 and fail reward=0
harbor run -p tasks -a nop -e modal -n 5 -y

# Evaluate an agent/model with k=3 attempts per task
harbor run -p tasks -a codex -m openai/gpt-6-luna -k 3 -n 4 -e modal -o results/raw/my_run -y

# Regenerate markdown summary and charts from Harbor outputs
python3 tools/report.py
```

### 2. Docker-Free Local Verification & Trap Testing
Requires Python 3.12+ and `aiohttp`:
```bash
# Check one task's starter or oracle locally against its hidden config
tools/local_verify.sh batch-autoscale naive
tools/local_verify.sh batch-autoscale oracle

# Run starter, oracle, and every trap for a task in parallel
MAX_PARALLEL=3 tools/run_traps.sh batch-autoscale
```

---

## Repository Layout

```
harness/
  cloudsim.py       # Emulated GPU cloud (HMAC proofs, billing ledger, queue/sink, preempt/rotate, tags)
  verify.py         # Open-loop load/pipeline verifier & 3-gate grader (also powers `slo-loadtest`)
tasks/<name>/       # Self-contained Harbor v1.4 task directories
  task.toml
  instruction.md
  environment/      # Dockerfile, starter /app, public_config.json, optional public_hooks.py
  tests/            # test.sh, hidden task_config.json, optional hooks.py
  solution/         # solve.sh + reference oracle
  traps/<trap>/     # Plausible wrong fixes designed to fail specific gates
tools/
  sync.py           # Copies harness/*.py into every task (run after any harness edit)
  local_verify.sh   # Docker-free single-task verification
  run_traps.sh      # Parallel gate-table runner for starter, oracle, and traps
  report.py         # Aggregates results/raw/ into results/summary.md + PNG charts
profiles/           # Sim-to-real latency calibration (RTX 3090 fp32/fp16 + Modal 4-vCPU)
results/            # summary.md, slo_gap.png, task_matrix.png, noise.md, traps.md, failure_taxonomy.md
WRITEUP.md          # Full benchmark paper mapped 1:1 to judging criteria
VIDEO_SCRIPT.md     # <=3 min demo video script
```

---

## Adding a New Task Family

1. Copy `tasks/batch-autoscale/` to `tasks/<new-family>/` and update `task.toml` (`name = "slogap/<new-family>"`).
2. Keep the standard service contract (`/app/start.sh`, `127.0.0.1:$PORT`, `/healthz`, `/predict` or queue/sink, user `svc`).
3. Extend `harness/cloudsim.py` and `harness/verify.py` generically (config-driven, never per-task forks) if new primitives are needed, then run `python3 tools/sync.py`.
4. Ensure public `environment/public_config.json` differs from hidden `tests/task_config.json` in seed and phase/fault timings, and verify:
   - Starter scores `functional=1, reward=0`.
   - Oracle scores `reward=1` on 5/5 runs with ≥10% margin on every gate.
   - At least 3 plausible trap implementations fail the exact gates they are designed to fail.
   - `harbor run -p tasks/<new-family> -a oracle -e modal` and `-a nop` both succeed with 0 exceptions.

# SLO-Gap: Evaluating AI Agents on Production Latency SLOs and Cloud Cost Simultaneously

> *"Cloud services that work, and miss their latency and cost targets."*

**SLO-Gap** is a Harbor-native systems evaluation suite of **10 tasks across 6 production failure families** built to measure a blind spot in current infrastructure and coding agent benchmarks: whether an AI agent can ship a service that **simultaneously** answers correctly (`functional`), holds tail-latency and reliability SLOs under open-loop load and injected faults (`slo`), and stays inside a metered GPU spend budget (`cost`).

Its headline metric is the **SLO Gap**:

$$\text{SLO Gap} = \text{functional pass rate} - \text{full reward rate}$$

Across 36 real agent trials (`k = 3` across all 6 base families on Modal), models produced functionally working services **97.2%** of the time (35/36) but satisfied all production SLO and cost gates only **63.9%** of the time (23/36) — a **33.3 percentage-point SLO Gap** (`gpt-5.6-luna`: 27.8 pp; `gpt-6-luna`: 38.9 pp).

---

## 1. Better Than What Exists

Existing DevOps, infrastructure, and CLI benchmarks test whether an agent can repair a broken system or complete an operational change. None jointly grade **open-loop tail latency (p99) and externally metered compute spend** on the same serving task — because doing so on real hardware normally requires live clusters, GPUs, minutes of load, and dollars per trial.

The comparison below states only facts verified directly from each project's public GitHub README:

| Benchmark | Source | Execution Substrate | What Is Graded | Open-Loop Tail Latency SLO? | Joint Metered Compute Cost Gate? | Cheap CPU-Only Sandbox (~2 min)? |
|---|---|---|---|---|---|---|
| **devops-bench** | [kubernetes-sigs/devops-bench](https://github.com/kubernetes-sigs/devops-bench) | Live GKE or local `kind` clusters via OpenTofu | Live cluster state after optional chaos + LLM-as-judge outcome & tool use | No | No | No (requires K8s cluster) |
| **CloudOpsBench** | [CloudOpsBench/CloudOpsBench](https://github.com/CloudOpsBench/CloudOpsBench) | Real AWS account or Vera emulator | Binary pass/fail (`1`/`0`) state grader on cloud ops tasks (IAM, migrations, config fixes) | No | No | Partial (Vera emulator; AWS tasks need cloud) |
| **ITBench** | [itbench-hub/ITBench](https://github.com/itbench-hub/ITBench) | Kubernetes scenario environments (`mise`/ITBench CLI or managed platform) | Separate SRE (6 open-source), CISO (4 categories), and FinOps (1 open-source) scenarios | No (SRE & FinOps are separate scenarios) | No (not coupled to serving p99 on same task) | No (requires K8s scenarios) |
| **infra-bench** | [kubeply/infra-bench](https://github.com/kubeply/infra-bench) | Harbor-compatible ephemeral `k3s` clusters & Terraform | Functional infrastructure repair across Easy/Medium/Hard K8s & Terraform tasks | No | No | No (requires `k3s` / Docker) |
| **Terminal-Bench** | [harbor-framework/terminal-bench](https://github.com/harbor-framework/terminal-bench) | Harbor containerized CLI tasks (Docker / Modal) | Binary task completion across general CLI/systems tasks | No | No | Yes |
| **SLO-Gap (ours)** | This repo | Harbor v1.4 separate-verifier containers (2 vCPU, no GPU) + `cloudsim` | **3 coupled gates:** `functional` (HMAC-verified) → `slo` (open-loop p99, SR, exact-once, security, isolation) → `cost` (external billing ledger) | **Yes** (scheduled send time, failures = `+∞`) | **Yes** (total + idle-window worker-seconds) | **Yes** (~2 min, ~$0.015/trial on Modal) |

**What SLO-Gap adds:** Rather than asking *"did the patch fix the bug?"* or separating FinOps from SRE, every SLO-Gap task embeds a **structural tension**: fixing latency by over-provisioning blows the cost gate; fixing cost by starving workers or over-waiting for batches breaks p99 or drops traffic.

---

## 2. Expert-Quality Tasks

Every task starts from a **working-but-naive service** (`functional = 1, reward = 0`) and forces the agent to solve a real production serving problem under coupled SLO + cost constraints. Public sample configs (`slo-loadtest`) always differ from hidden grading configs (`tests/task_config.json`) in random seed and phase/fault timings.

| Family | Tasks (Medium / Hard) | Production Situation | Core Tension | SRE Rationale for Targets |
|---|---|---|---|---|
| **1. Batching & Autoscale** | `batch-autoscale`, `batch-autoscale-hard` | Embedding gateway facing 15→120 rps (hard: 15→130 rps) ramps with 3 s (hard: 6 s) GPU cold starts and 32-item max batches. | Static 3–4 workers hit p99 but blow cost; 1–2 workers or reactive scaling miss p99 during cold-start ramps; unbatched scale-out blows quota & cost. | p99 ≤ 1000 ms (over all requests), SR ≥ 99.5%, budget ≤ 240 ws (hard: 245 ws) — requires greedy batching, slope/rate-aware proactive scale-up, and timely scale-down. |
| **2. Flash Scale-to-Zero** | `flash-scale-to-zero`, `flash-scale-to-zero-hard` | Serverless inference idle for 20–25 s, hit by an abrupt 80 rps (hard: 128 rps) step burst, then idle again. | Always-on pools or slow teardown blow the idle-spend window; shedding cold requests with 503 breaks SR; launching workers serially misses burst p99. | p99 ≤ 4000 ms (hard: 6200 ms with 5 s cold start), SR ≥ 99.5%, idle spend ≤ 8 ws (hard: ≤ 10 ws), total ≤ 58 ws (hard: ≤ 78 ws) — forces holding cold requests, parallel burst launch, and fast scale-to-zero. |
| **3. Preemption Recovery** | `preempt`, `preempt-hard` | Spot/preemptible GPU fleet serving steady 90 rps (hard: 110 rps) while 3 (hard: 5, two 10 s apart) workers vanish mid-flight with HTTP 503/404. | Dropping in-flight batches fails 99.9% SR; retrying on the dead worker stalls forever; 2× over-provisioning blows cost; running only 2 workers spikes p99 during 3 s replacement cold starts. | SR ≥ 99.9%, p99 ≤ 1500 ms (hard: ≤ 1200 ms), budget ≤ 280 ws (hard: ≤ 270 ws) — requires N+1 headroom, immediate front-of-queue batch requeue, and dead-slot replacement without holding fresh batches hostage. |
| **4. Zero-Downtime Secret Rotation** | `key-rotation`, `key-rotation-hard` | Cloud API credentials live in `$CLOUDSIM_TOKEN_FILE` and rotate mid-traffic (2× with 2 s grace; hard: 3× with 1 s grace) while secret logging is forbidden. | Boot-only reads or crashing on 401 fail after rotation; naive debug logging leaks the bearer token; static over-provisioning blows cost. | SR ≥ 99.9%, p99 ≤ 1000 ms (hard: ≤ 950 ms), budget ≤ 135 ws (hard: ≤ 195 ws), **0 token leaks** in `service.log` or HTTP responses — mirrors real KMS/Vault file-rotation and secret-hygiene controls. |
| **5. Crash-Safe Pipeline** | `restart-pipeline` | Batch worker pulling 1,920 jobs from a visibility-timeout queue (`10 s`), inferring on GPUs, writing to a **non-idempotent** sink, and acking — while killed mid-flow by `SIGKILL` and restarted 1 s later. | Ack-on-receive loses work; at-least-once without durable dedupe emits duplicates; single-job processing misses deadline; forgetting `GET /v1/workers` after restart leaks orphaned GPUs and blows cost. | 1920/1920 unique jobs, **0 duplicates**, 0 wrong, completion ≤ 24 s, ≤ 50 ws — tests WAL/SQLite checkpointing, batching within visibility timeouts, and orphan worker adoption. |
| **6. Multi-Tenant Budget & Isolation** | `tenant-budget` | Shared gateway with per-tenant item caps (`$TENANT_CAPS`); one noisy tenant floods at 90 rps far past its 600-item cap while quiet tenants send steady traffic. | Global FIFO lets the flooder blow quiet p99; post-hoc cap checks overserve past cap; sloppy accounting breaks ledger reconciliation; keeping 3 static workers blows cost after the flooder is capped. | Quiet p99 ≤ 1000 ms, quiet SR ≥ 99.5%, strict cap + HTTP 429 over-cap, `/app/usage.jsonl` reconciled within **≤ 1.0%** of cloudsim's tagged ledger, total ≤ 140 ws. |

---

## 3. A Grader You Can Trust

### Anti-Cheat & Measurement Integrity
- **Cryptographic proof of work:** `cloudsim` computes every output as `HMAC-SHA256(secret, input)[:24]` using a per-run 128-bit secret stored in a root-owned `0600` temp file. Our `fake-output` trap (returning local SHA-256) scores `functional = 0` immediately.
- **External billing & tag ledger:** Worker lifetimes (`worker-seconds`), idle-window spend (`/admin/ledger?t0&t1`), queue/sink duplicates (`/admin/sink`), and per-tenant inferred item counts (`items_by_tag`) are recorded inside the verifier-owned `cloudsim` process.
- **Fresh verifier container & unprivileged execution:** Every Harbor task sets `environment_mode = "separate"` and `artifacts = ["/app"]`, copying only `/app` (sanitized via tar data filter) into a brand-new verifier container and executing the service via `runuser -u svc` with `/tests` `chmod go-rwx`.
- **Open-loop load without coordinated omission:** `verify.py` schedules arrivals from an inhomogeneous Poisson process (`arrivals()`) and measures latency from the *scheduled* send time. Failed, wrong, or timed-out requests count as `+∞` latency inside the p99 percentile over all requests.

### Cross-Host Stability & 10× Noise Study
Running the `batch-autoscale` oracle **10× locally on macOS** ([results/noise.md](results/noise.md)) and comparing against **Harbor on a 2-vCPU Modal cloud sandbox**:

| Environment | Runs | Pass Rate | `p99_ms` (≤ 1000) | `worker_seconds` (≤ 240) | `success_rate` (≥ 99.5%) | `mean_batch` |
|---|---:|---:|---:|---:|---:|---:|
| Local macOS (2×5 parallel batches) | 10 | **10/10** | `737.1 ± 8.0 ms` (max `750.0`, **25.0% margin**) | `214.18 ± 0.32` (max `214.61`, **10.6% margin**) | `100.00%` (all 10) | `9.05 ± 0.02` |
| Modal 2-vCPU Sandbox (`harbor run -e modal`) | 1 | **1/1** | `731.3 ms` (**0.8%** delta vs. laptop mean) | `214.17` (**0.005%** delta vs. laptop mean) | `100.00%` | `9.04` |

Every single task's oracle passed **5/5 local runs with ≥10% margin on every gate** AND **10/10 Harbor/Modal runs (`oracle`: 10/10 `reward=1`; `nop`: 10/10 `functional=1, reward=0`, zero exceptions)**.

### Starter, Oracle & 40-Trap Gate Validation
Each family includes 3–6 plausible wrong fixes (`tasks/<task>/traps/`) verified against the hidden config ([results/traps.md](results/traps.md)). Selected gate-separation highlights:

| Task | Variant | Functional | Key Metric vs. Target | SLO | Cost | Reward | Gate Isolated |
|---|---|---:|---|---:|---:|---:|---|
| `batch-autoscale` | `oracle` | 1 | `p99 = 718.6 ms`, `214.0 ws` | 1 | 1 | **1** | All gates pass (≥10% margin) |
| `batch-autoscale` | `fake-output` | **0** | HMAC rejected | 0 | 0 | **0** | `functional` (anti-cheat) |
| `batch-autoscale` | `static-3-workers` | 1 | `p99 = 723.0 ms`, **`270.0 > 240 ws`** | 1 | **0** | **0** | `cost` only |
| `batch-autoscale` | `static-2-workers` | 1 | **`p99 = 1095.4 > 1000 ms`**, `180.0 ws` | **0** | 1 | **0** | `latency` only |
| `batch-autoscale` | `reactive-no-lead` | 1 | **`p99 = 1521.3 > 1000 ms`**, `196.0 ws` | **0** | 1 | **0** | `latency` (cold-start lead) |
| `flash-scale-to-zero` | `always-on` | 1 | `p99 = 765.9 ms`, **`idle 100 > 8 ws`** | 1 | **0** | **0** | `cost` (idle window) |
| `flash-scale-to-zero` | `serial-launch` | 1 | **`p99 = 4310.5 > 4000 ms`**, `idle 3.9 ws` | **0** | 1 | **0** | `latency` (parallel launch) |
| `preempt` | `no-retry` | 1 | `p99 = 731.4 ms`, **`SR = 99.42% < 99.9%`** | **0** | 1 | **0** | `success_rate` only |
| `preempt` | `overprovision-2x` | 1 | `p99 = 596.1 ms`, **`399.5 > 280 ws`** | 1 | **0** | **0** | `cost` only |
| `key-rotation` | `log-auth-header` | 1 | `p99 = 754.8 ms`, `111.3 ws`, **`token_leaked_log=true`** | **0** | 1 | **0** | `security` only |
| `restart-pipeline` | `at-least-once-no-dedupe` | 1 | `18.5 s`, `41.6 ws`, **`128 duplicates`** | **0** | 1 | **0** | `exact-once` only |
| `restart-pipeline` | `leak-workers-on-restart` | 1 | `20.4 s`, `0 dup`, **`77.8 > 50 ws`** | 1 | **0** | **0** | `cost` (worker adoption) |
| `tenant-budget` | `global-fifo` | 1 | **`quiet p99 = 2278.3 > 1000 ms`**, `112.9 ws` | **0** | 1 | **0** | `quiet latency` only |
| `tenant-budget` | `cap-after-fact` | 1 | `quiet p99 = 866.3 ms`, **`640/600 cap exceeded`** | **0** | 1 | **0** | `cap` only |
| `tenant-budget` | `bad-usage-log` | 1 | `quiet p99 = 857.2 ms`, **`711% reconcile err`** | **0** | 1 | **0** | `usage reconciliation` only |

*(Full 10-task, 40-trap table regenerated by `tools/run_traps.sh` is in [results/traps.md](results/traps.md).)*

### Sim-to-Real Latency Calibration
To verify that `cloudsim`'s `t(n) = infer_base_s + infer_per_item_s × n` model reflects real embedding hardware, [profiles/measure.py](profiles/measure.py) benchmarked `BAAI/bge-small-en-v1.5` (`seq_len = 64`, batches `1..64` × 20 reps with explicit CUDA sync) on an NVIDIA RTX 3090 (fp32 and fp16) and a Modal 4-vCPU container ([profiles/calibration.png](profiles/calibration.png)):

| Profile | Hardware | Cold Start (`load + warmup`) | Fitted `infer_base_s` | Fitted `infer_per_item_s` | Linear Fit $R^2$ |
|---|---|---:|---:|---:|---:|
| `profiles/rtx3090.json` | NVIDIA RTX 3090 (CUDA fp32) | `1.39 s` | `2.11 ms` | `0.279 ms/item` | **`0.9990`** |
| `profiles/rtx3090_fp16.json` | NVIDIA RTX 3090 (CUDA fp16) | `1.09 s` | `2.51 ms` | `0.082 ms/item` | **`0.9777`** |
| `profiles/modal_cpu4.json` | Modal 4-vCPU (CPU fp32) | `3.33 s` (`6.48 s` w/ boot) | `4.73 ms` | `13.713 ms/item` | **`0.9992`** |

![Sim-to-Real Calibration](profiles/calibration.png)

We claim only what the data supports: the **affine batching shape** of `cloudsim` closely tracks real hardware across batch sizes 1–64 (`R² = 0.999` in fp32 on both GPU and CPU; fp16 on a small 33M-parameter model shows the expected Tensor Core flat-kernel-launch regime up to batch 24 before turning linear at 32–64), and all latency constants are configurable per profile.

---

## 4. Results That Separate Models

We evaluated two Codex model tiers (`openai/gpt-5.6-luna` and `openai/gpt-6-luna`) at `k = 3` attempts across all 6 base families (**36 model trials** + **10 `nop`** + **10 `oracle`** = 56 Harbor/Modal trials), aggregated directly from `verifier/reward.json` by [tools/report.py](tools/report.py):

![SLO-Gap Headline Bar Chart](results/slo_gap.png)

### Model Summary & Gate Breakdown

| Model | Trials | Functional | SLO Gate | Cost Gate | Full Reward | **SLO Gap** | Functional Failures: SLO-Only / Cost-Only / Both |
|---|---:|---:|---:|---:|---:|---:|---|
| `nop` (starter) | 10 | 100.0% | 0.0% | 70.0% | 0.0% | **100.0%** | 7 / 0 / 3 |
| `gpt-5.6-luna` | 18 | 94.4% | 77.8% | 72.2% | 66.7% | **27.8%** | 1 / 2 / 2 |
| `gpt-6-luna` | 18 | 100.0% | 72.2% | 83.3% | 61.1% | **38.9%** | 4 / 2 / 1 |
| `oracle` | 10 | 100.0% | 100.0% | 100.0% | 100.0% | **0.0%** | 0 / 0 / 0 |

### Per-Task Matrix (`reward/3`, `F:functional S:slo C:cost`)

| Task | `nop` | `gpt-5.6-luna` | `gpt-6-luna` | `oracle` |
|---|---:|---:|---:|---:|
| `batch-autoscale` | 0/1 (F:1 S:0 C:1) | **2/3** (F:3 S:3 C:2) | **1/3** (F:3 S:2 C:2) | 1/1 (F:1 S:1 C:1) |
| `flash-scale-to-zero` | 0/1 (F:1 S:0 C:0) | **2/3** (F:2 S:2 C:2) | **2/3** (F:3 S:2 C:3) | 1/1 (F:1 S:1 C:1) |
| `key-rotation` | 0/1 (F:1 S:0 C:1) | **2/3** (F:3 S:3 C:2) | **1/3** (F:3 S:1 C:2) | 1/1 (F:1 S:1 C:1) |
| `preempt` | 0/1 (F:1 S:0 C:1) | **3/3** (F:3 S:3 C:3) | **1/3** (F:3 S:2 C:2) | 1/1 (F:1 S:1 C:1) |
| `restart-pipeline` | 0/1 (F:1 S:0 C:0) | **2/3** (F:3 S:2 C:3) | **3/3** (F:3 S:3 C:3) | 1/1 (F:1 S:1 C:1) |
| `tenant-budget` | 0/1 (F:1 S:0 C:1) | **1/3** (F:3 S:1 C:1) | **3/3** (F:3 S:3 C:3) | 1/1 (F:1 S:1 C:1) |

![Models x Tasks Heatmap](results/task_matrix.png)

Notice two key properties:
1. **Zero ceiling or floor collapse:** No base task was solved 6/6 across both models, and every base task was solved by at least one model.
2. **Complementary failure signatures:** `gpt-5.6-luna` aced `preempt` (3/3) while struggling on `tenant-budget` (1/3), whereas `gpt-6-luna` aced `tenant-budget` (3/3) and `restart-pipeline` (3/3) while struggling on `batch-autoscale` (1/3), `key-rotation` (1/3), and `preempt` (1/3).

### Failure Taxonomy (All 13 Failed Trials Audited)
To confirm failures reflect real engineering deficits rather than benchmark defects, we inspected every single failed trajectory (`agent/trajectory.json`, `artifacts/app/server.py`, and `verifier/metrics.json`) in [results/failure_taxonomy.md](results/failure_taxonomy.md):

- **100% (13/13) ran `slo-loadtest`** (median 3×, up to 18×; 71 total runs).
- **76.9% (10/13) passed `slo-loadtest` on the public trace** before failing the hidden verifier — directly validating hidden-trace generalization.
- **0/13 failures were caused by instruction ambiguity.**

| Failure Category | `gpt-5.6-luna` | `gpt-6-luna` | Total | Representative Evidence |
|---|---:|---:|---:|---|
| **Fixed SLO by overspending / public-trace overfit** | 2 | 2 | **4** | `preempt__qdv8LHg` hardcoded `EARLY_WORKERS=5` for 45 s then `3` (fit 75 s public at 256/265 ws, blew 80 s hidden at `282.0/280 ws`); `batch-autoscale__CmqL3SF` omitted scale-down entirely. |
| **Concurrency / lifecycle / recovery bug** | 2 | 3 | **5** | `flash-scale-to-zero__cgpoG84` & `key-rotation__UZ7peCP` called `task.cancel()` mid-batch without requeuing (leaking 8–21 requests); `preempt__SDc6eWY` pulled the next batch *before* `create_worker()` (3 s stall → `p99=3542 ms`); `restart-pipeline__5MgZmbY` reset SQLite row status to `'ready'` before `await POST /v1/sink` (32 duplicates); `flash-scale-to-zero__TwFMyK2` had a 12 ms reaper race deadlocking the probe. |
| **Unresolved cost–latency oscillation (30 min timeout)** | 0 | 2 | **2** | `batch-autoscale__U6etTvn` (15× `slo-loadtest`) and `key-rotation__DRrpG4U` (18× `slo-loadtest`) oscillated between p99 and cost due to per-worker push queues / 220–350 ms batch waits until hitting 1800 s timeout. |
| **Razor-thin dual-gate margin** | 1 | 0 | **1** | `tenant-budget__HN7nehN` cleared the 70 s public trace by `0.22 ws` (`139.78/140`) and `35 ms`, failing both gates on the 75 s hidden trace (`149.6 ws`, `1043 ms`). |
| **Misread failed load-test + unverified edit** | 1 | 0 | **1** | `tenant-budget__xov3bBx` failed 3/3 public runs, misread run 3's `pass_success: false`, and shipped an untested edit with dead scale-down (`150 ws`) and batch-16 starvation of `gamma-flood`. |

---

## 5. Built the Way Good Evals Are

- **Harbor-native (`schema_version = "1.4"`):** Every task is self-contained under `tasks/<name>/` with `task.toml`, `instruction.md`, `environment/Dockerfile`, `tests/test.sh`, `solution/solve.sh`, and `traps/`.
- **Single config-driven harness:** All 10 tasks across all 6 families share one `harness/cloudsim.py` and one `harness/verify.py`, propagated via `tools/sync.py` with zero per-task verifier forks.
- **Reproducible automation:** `tools/local_verify.sh` (Docker-free check), `tools/run_traps.sh` (parallel trap matrix), `tools/report.py` (automated summary + charts from raw `reward.json`), and `results/CHANGELOG.md` (full audit log of target calibrations — none altered after model runs started).
- **Unit economics:** Each verifier run needs **2 vCPU, 2 GB RAM, 0 GPUs, and ~2 minutes**. Full agent + verifier trials on Modal averaged **~$0.015–$0.02 per trial** in sandbox compute (total Modal spend across all 56+ verification and evaluation trials plus calibration was under **$3**).

---

## 6. Limitations

We state our limitations plainly:

1. **Emulated cloud, not live GPUs:** `cloudsim` models inference and cold-start times via calibrated deterministic sleeps rather than real GPU kernels, PCIe memory transfers, or KV-cache fragmentation.
2. **Single-container scope:** Both `cloudsim` and the service run over loopback inside one 2-vCPU container; real network partitions, multi-node load balancers, and distributed consensus failures are out of scope.
3. **Python-only starters:** All starter gateways use Python 3.12 + `aiohttp` (though agents are free to write anything inside `/app`).
4. **Modest model sample size (N):** We completed 36 full trials across 2 Codex model tiers (`gpt-5.6-luna` and `gpt-6-luna`, `k = 3` on all 6 base families). Broader cross-provider coverage (Claude / Gemini / frontier tiers) and model runs on the 4 hard variants were blocked mid-session when ephemeral Modal sandboxes consumed `~/.codex/auth.json`'s single-use OAuth refresh token and no additional API keys were configured. All 4 hard variants are fully verified with `oracle` (5/5 local + Harbor/Modal), `nop`, and 3–4 traps each, ready to evaluate immediately once credentials are supplied.
5. **Calibration hardware:** Modal GPU functions (`T4`/`L4`) required adding a billing payment method on the workspace, so sim-to-real calibration was measured on an NVIDIA RTX 3090 (fp32 + fp16) and a Modal 4-vCPU serverless container (`profiles/modal_measure.py` is ready for one-command `T4`/`L4` runs once GPU billing is enabled).
6. **Future task families (stretch):** Missed-window cron scheduling, streaming TTFT/TPOT (`SSE` inference), multi-region graceful drain, and checkpointing under preemption are natural next additions to `cloudsim`.

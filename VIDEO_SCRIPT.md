# SLO-Gap Demo Video Script (≤ 3 minutes)

Target runtime: **2:30 – 2:45** (1080p screen recording: terminal + browser/viewer showing charts).

---

## 0:00 – 0:25 | Hook & Thesis
**Visual:** Title slide / `README.md` top banner showing the tagline and 3-gate funnel (`functional → slo → cost`).

**Voiceover:**
> "Existing infrastructure and DevOps evals ask one question: *does the service work?*
> In production, a service that works — and misses its p99 latency SLO or blows its GPU budget — is still broken.
> **SLO-Gap** grades all three gates simultaneously: functional correctness, tail latency & reliability under open-loop load with faults, and metered GPU spend. Our headline metric is the **SLO Gap**: the fraction of models that pass functional tests yet fail production SLO or cost targets."

---

## 0:25 – 1:15 | Live Demo: Starter Fails SLO, Oracle Passes, Traps Fail Their Gates
**Visual:** Split terminal in `./slogap`.

1. Run starter on `batch-autoscale` (or show live output of `tools/local_verify.sh batch-autoscale naive` / `slo-loadtest` inside container):
   ```bash
   tools/local_verify.sh batch-autoscale naive
   ```
   **Highlight on screen:**
   - `"functional": true` (5/5 probe requests return valid HMAC outputs)
   - `"success_rate": 0.005` (0.5% under the 15→120 rps open-loop ramp!)
   - `"slo": false, "reward": 0`

2. Explain `cloudsim` in one sentence:
   > "Every output is `HMAC(verifier_secret, input)` so compute can't be faked; cost comes from the verifier's own billing ledger; and latency is dominated by calibrated sleeps so a 2-vCPU sandbox reproduces laptop p99 within 1% — ~2 minutes and ~$0.015 per trial, no GPU required."

3. Show `results/traps.md` for `batch-autoscale`:
   - `fake-output` → `functional=0` (HMAC catches cheating)
   - `static-3-workers` → `p99=723 ms` (`slo=1`), **`worker_seconds=270 > 240` (`cost=0`)**
   - `static-2-workers` → `worker_seconds=180` (`cost=1`), **`p99=1095 ms > 1000` (`slo=0`)**
   - `reactive-no-lead` → **`p99=1521 ms` (`slo=0`)** during 3 s cold-start ramp
   - `oracle` → `p99=737 ± 8 ms`, `214.2 ± 0.3 ws`, `10/10` pass!

---

## 1:15 – 1:50 | Breadth & Sim-to-Real Calibration
**Visual:** Quick scroll through the 10-task table (6 families: `batch-autoscale`, `flash-scale-to-zero`, `preempt`, `key-rotation`, `restart-pipeline`, `tenant-budget` + 4 hard variants), then open `profiles/calibration.png`.

**Voiceover:**
> "We built 10 Harbor tasks across 6 production failure families — bursty scale-to-zero with idle spend windows, mid-flight GPU preemption, zero-downtime secret rotation with log-leak checks, exact-once queue pipelines across `SIGKILL` restarts, and noisy-neighbor multi-tenant budgets with ledger reconciliation.
> To ground the simulator, we benchmarked `BAAI/bge-small-en-v1.5` across batch sizes 1 to 64 on an RTX 3090 (`R²=0.999` fp32, `0.978` fp16) and Modal 4-vCPU (`R²=0.999`), showing `cloudsim`'s configurable `base + per_item × n` curve matches real hardware batching."

---

## 1:50 – 2:35 | Model Results & Failure Taxonomy
**Visual:** Open `results/slo_gap.png`, then `results/task_matrix.png`, then highlight key bullets from `results/failure_taxonomy.md`.

**Voiceover:**
> "Evaluating Codex agents on Harbor + Modal across 36 trials (`k=3` across all 6 base families):
> - **97.2%** of trials produced a functionally working service — yet only **63.9%** met both SLO and cost targets: a **33.3 percentage-point SLO Gap** (`gpt-5.6-luna`: 27.8 pp; `gpt-6-luna`: 38.9 pp).
> - Reading all 13 failure trajectories: **100%** ran `slo-loadtest`, and **77%** actually *passed* on the public trace before failing the hidden verifier — because of hardcoded public-trace schedules, mid-batch cancellation leaks, SQLite state races, or spending 18 load-test loops oscillating between latency and cost."

---

## 2:35 – 2:50 | Close
**Visual:** Quick terminal snippet of `harbor run -p tasks -a oracle -e modal`.

**Voiceover:**
> "SLO-Gap is open, Harbor-native, and runs on cheap CPU sandboxes in 2 minutes per trial — finally making production SLO and cloud cost trade-offs first-class grading criteria."

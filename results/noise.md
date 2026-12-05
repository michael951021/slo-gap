# `batch-autoscale` Oracle Noise Study (N = 10)

## Setup
- **Task:** `tasks/batch-autoscale` (hidden `tests/task_config.json`, seed `918273`, 90 s open-loop trace, 6,182 requests)
- **Solution:** `tasks/batch-autoscale/solution/server.py` (unchanged oracle)
- **Targets:** `p99_ms <= 1000`, `success_rate >= 99.5%`, `worker_seconds <= 240`, `wrong == 0`
- **Execution:** 10 runs executed via `harness/verify.py` in 2 batches of 5 parallel runs (distinct `--sim-port` / `--svc-port` pairs) on an 8-core macOS host (Python 3.12.9, `ulimit -n 4096`).

## Per-Run Results

| Run | Reward | `p99_ms` | `success_rate` | `worker_seconds` | `mean_batch` | `peak_workers` |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 743.51 | 100.00% | 214.17 | 9.09 | 4 |
| 2 | 1 | 726.86 | 100.00% | 214.56 | 9.06 | 4 |
| 3 | 1 | 737.25 | 100.00% | 214.47 | 9.05 | 4 |
| 4 | 1 | 746.73 | 100.00% | 214.61 | 9.06 | 4 |
| 5 | 1 | 732.17 | 100.00% | 214.46 | 9.04 | 4 |
| 6 | 1 | 725.89 | 100.00% | 214.01 | 9.03 | 4 |
| 7 | 1 | 732.69 | 100.00% | 214.06 | 9.04 | 4 |
| 8 | 1 | 738.59 | 100.00% | 213.69 | 9.03 | 4 |
| 9 | 1 | 750.01 | 100.00% | 213.87 | 9.08 | 4 |
| 10 | 1 | 737.37 | 100.00% | 213.92 | 9.04 | 4 |

All 10 runs recorded `0` cloudsim rejects (`401`, `409`, `425`, `413`, `429`) and `0` wrong outputs.

## Summary Statistics & Margin vs. Target

| Metric | Target | Min | Max | Mean | Std (sample) | Mean Margin vs. Target | Worst-Case Margin |
|---|---:|---:|---:|---:|---:|---:|---:|
| `p99_ms` | `<= 1000` | 725.89 | 750.01 | 737.11 | 8.01 | 26.29% below cap | 25.00% below cap |
| `success_rate` | `>= 99.50%` | 100.00% | 100.00% | 100.00% | 0.00% | +0.50 pp (0% of error budget used) | +0.50 pp |
| `worker_seconds` | `<= 240` | 213.69 | 214.61 | 214.18 | 0.32 | 10.76% below budget | 10.58% below budget |
| `mean_batch` | — | 9.03 | 9.09 | 9.05 | 0.02 | — | — |
| `peak_workers` | `<= 16` | 4 | 4 | 4.00 | 0.00 | 75.00% below quota | 75.00% below quota |

## Takeaway
- **Pass rate:** **10/10** (`reward = 1` on every run).
- **Stability:** Run-to-run jitter is very low (`p99_ms` std = 8.01 ms / 1.09% CV; `worker_seconds` std = 0.32 s / 0.15% CV; `mean_batch` std = 0.02).
- **Margins:** Every gated metric exceeds the >= 10% headroom guideline on both mean and worst-case runs (25.00% worst-case latency headroom, 10.58% worst-case cost headroom, 100.00% success rate). No target or oracle adjustments are needed.

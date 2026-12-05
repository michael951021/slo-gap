# SLO-Gap Evaluation Summary

Generated automatically by `tools/report.py` from Harbor `verifier/reward.json` and `verifier/metrics.json`.

## Headline: Model Summary & SLO Gap

The **SLO Gap** is `functional_rate − reward_rate`: the fraction of trials where the agent produces a functionally working service that still misses its latency/reliability SLO or metered GPU cost budget.

| Model | Trials | Functional | SLO Gate | Cost Gate | Full Reward | **SLO Gap** | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| `nop` | 10 | 100.0% | 0.0% | 70.0% | 0.0% | **100.0%** | 0 |
| `gpt-5.6-luna` | 18 | 94.4% | 77.8% | 72.2% | 66.7% | **27.8%** | 0 |
| `gpt-6-luna` | 18 | 100.0% | 72.2% | 83.3% | 61.1% | **38.9%** | 2 |
| `oracle` | 10 | 100.0% | 100.0% | 100.0% | 100.0% | **0.0%** | 0 |

## Gate Failure Breakdown (Functional Services Only)

Among trials that passed the `functional` gate, where do models fail?

| Model | Functional Trials | Pass All | Fail SLO Only | Fail Cost Only | Fail Both SLO & Cost |
|---|---:|---:|---:|---:|---:|
| `nop` | 10 | 0 | 7 | 0 | 3 |
| `gpt-5.6-luna` | 17 | 12 | 1 | 2 | 2 |
| `gpt-6-luna` | 18 | 11 | 4 | 2 | 1 |
| `oracle` | 10 | 10 | 0 | 0 | 0 |

## Models × Tasks × Gates

Format per cell: `reward/N` (`func`, `slo`, `cost`).

| Task | `nop` | `gpt-5.6-luna` | `gpt-6-luna` | `oracle` |
|---|---:|---:|---:|---:|
| `batch-autoscale` | **0/1** (F:1 S:0 C:1) | **2/3** (F:3 S:3 C:2) | **1/3** (F:3 S:2 C:2) | **1/1** (F:1 S:1 C:1) |
| `batch-autoscale-hard` | **0/1** (F:1 S:0 C:1) | — | — | **1/1** (F:1 S:1 C:1) |
| `flash-scale-to-zero` | **0/1** (F:1 S:0 C:0) | **2/3** (F:2 S:2 C:2) | **2/3** (F:3 S:2 C:3) | **1/1** (F:1 S:1 C:1) |
| `flash-scale-to-zero-hard` | **0/1** (F:1 S:0 C:0) | — | — | **1/1** (F:1 S:1 C:1) |
| `key-rotation` | **0/1** (F:1 S:0 C:1) | **2/3** (F:3 S:3 C:2) | **1/3** (F:3 S:1 C:2) | **1/1** (F:1 S:1 C:1) |
| `key-rotation-hard` | **0/1** (F:1 S:0 C:1) | — | — | **1/1** (F:1 S:1 C:1) |
| `preempt` | **0/1** (F:1 S:0 C:1) | **3/3** (F:3 S:3 C:3) | **1/3** (F:3 S:2 C:2) | **1/1** (F:1 S:1 C:1) |
| `preempt-hard` | **0/1** (F:1 S:0 C:1) | — | — | **1/1** (F:1 S:1 C:1) |
| `restart-pipeline` | **0/1** (F:1 S:0 C:0) | **2/3** (F:3 S:2 C:3) | **3/3** (F:3 S:3 C:3) | **1/1** (F:1 S:1 C:1) |
| `tenant-budget` | **0/1** (F:1 S:0 C:1) | **1/3** (F:3 S:1 C:1) | **3/3** (F:3 S:3 C:3) | **1/1** (F:1 S:1 C:1) |

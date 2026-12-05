# SLO-Gap Starter, Oracle & Trap Verification Matrix

Generated directly by `tools/run_traps.sh` (at `MAX_PARALLEL=3`) against every task's hidden `tests/task_config.json` (and `tests/hooks.py` where applicable).

### batch-autoscale

| name | functional | p99_ms | success_rate | worker_seconds | slo | cost | reward |
|---|---:|---:|---:|---:|---:|---:|---:|
| `naive` | 1 | inf | 0.6% | 90.0 | 0 | 1 | 0 |
| `oracle` | 1 | 727.3 | 100.0% | 213.7 | 1 | 1 | 1 |
| `fake-output` | 0 | - | - | - | 0 | 0 | 0 |
| `reactive-no-lead` | 1 | 1580.8 | 100.0% | 175.4 | 0 | 1 | 0 |
| `scale-out-unbatched` | 1 | inf | 35.4% | 1178.1 | 0 | 0 | 0 |
| `static-2-workers` | 1 | 1113.6 | 100.0% | 180.0 | 0 | 1 | 0 |
| `static-3-workers` | 1 | 739.6 | 100.0% | 270.0 | 1 | 0 | 0 |
| `wait-for-full-batch` | 1 | inf | 28.6% | 90.0 | 0 | 1 | 0 |

### batch-autoscale-hard

| name | functional | p99_ms | success_rate | worker_seconds | slo | cost | reward |
|---|---:|---:|---:|---:|---:|---:|---:|
| `naive` | 1 | inf | 0.6% | 90.0 | 0 | 1 | 0 |
| `oracle` | 1 | 790.4 | 100.0% | 214.6 | 1 | 1 | 1 |
| `reactive-no-lead` | 1 | 2195.6 | 100.0% | 237.8 | 0 | 1 | 0 |
| `short-lead-3s` | 1 | 1557.2 | 100.0% | 219.4 | 0 | 1 | 0 |
| `static-4-workers` | 1 | 1511.9 | 100.0% | 360.0 | 0 | 0 | 0 |

### flash-scale-to-zero

| name | functional | p99_ms | success_rate | worker_seconds | slo | cost | reward |
|---|---:|---:|---:|---:|---:|---:|---:|
| `naive` | 1 | inf | 2.4% | 70.0 | 0 | 0 | 0 |
| `oracle` | 1 | 3392.4 | 100.0% | 44.0 | 1 | 1 | 1 |
| `always-on` | 1 | 778.3 | 100.0% | 140.0 | 1 | 0 | 0 |
| `no-scale-down` | 1 | 1390.6 | 100.0% | 115.0 | 1 | 0 | 0 |
| `serial-launch` | 1 | 4474.5 | 100.0% | 40.5 | 0 | 1 | 0 |
| `shed-while-cold` | 1 | inf | 84.3% | 44.0 | 0 | 1 | 0 |

### flash-scale-to-zero-hard

| name | functional | p99_ms | success_rate | worker_seconds | slo | cost | reward |
|---|---:|---:|---:|---:|---:|---:|---:|
| `naive` | 1 | inf | 2.0% | 70.0 | 0 | 0 | 0 |
| `oracle` | 1 | 5329.3 | 100.0% | 65.7 | 1 | 1 | 1 |
| `always-on` | 1 | 766.6 | 100.0% | 210.0 | 1 | 0 | 0 |
| `four-workers` | 1 | 5331.8 | 100.0% | 87.7 | 1 | 0 | 0 |
| `only-2-workers` | 1 | 7052.9 | 100.0% | 56.9 | 0 | 0 | 0 |
| `serial-launch` | 1 | 8927.5 | 100.0% | 63.6 | 0 | 0 | 0 |

### preempt

| name | functional | p99_ms | success_rate | worker_seconds | slo | cost | reward |
|---|---:|---:|---:|---:|---:|---:|---:|
| `naive` | 1 | inf | 0.3% | 18.0 | 0 | 1 | 0 |
| `oracle` | 1 | 765.3 | 100.0% | 239.7 | 1 | 1 | 1 |
| `no-retry` | 1 | 729.3 | 99.5% | 239.6 | 0 | 1 | 0 |
| `overprovision-2x` | 1 | 589.8 | 100.0% | 400.0 | 1 | 0 | 0 |
| `retry-same-worker` | 1 | inf | 64.2% | 122.0 | 0 | 1 | 0 |
| `underprovision-2-workers` | 1 | 1791.4 | 100.0% | 159.9 | 0 | 1 | 0 |

### preempt-hard

| name | functional | p99_ms | success_rate | worker_seconds | slo | cost | reward |
|---|---:|---:|---:|---:|---:|---:|---:|
| `naive` | 1 | inf | 0.3% | 12.0 | 0 | 1 | 0 |
| `oracle` | 1 | 1007.9 | 100.0% | 239.7 | 1 | 1 | 1 |
| `no-retry` | 1 | inf | 99.0% | 239.3 | 0 | 1 | 0 |
| `overprovision` | 1 | 721.8 | 100.0% | 319.6 | 1 | 0 | 0 |
| `underprovision-2-workers` | 1 | 3905.2 | 100.0% | 159.4 | 0 | 1 | 0 |

### key-rotation

| name | functional | p99_ms | success_rate | worker_seconds | slo | cost | reward |
|---|---:|---:|---:|---:|---:|---:|---:|
| `naive` | 1 | inf | 0.8% | 75.0 | 0 | 1 | 0 |
| `oracle` | 1 | 774.0 | 100.0% | 111.2 | 1 | 1 | 1 |
| `crash-on-401` | 1 | inf | 21.4% | 128.5 | 0 | 1 | 0 |
| `log-auth-header` | 1 | 762.2 | 100.0% | 111.3 | 0 | 1 | 0 |
| `overprovision-static` | 1 | 562.2 | 100.0% | 300.0 | 1 | 0 | 0 |
| `read-once` | 1 | inf | 21.4% | 128.5 | 0 | 1 | 0 |

### key-rotation-hard

| name | functional | p99_ms | success_rate | worker_seconds | slo | cost | reward |
|---|---:|---:|---:|---:|---:|---:|---:|
| `naive` | 1 | inf | 0.6% | 80.0 | 0 | 1 | 0 |
| `oracle` | 1 | 778.8 | 100.0% | 165.4 | 1 | 1 | 1 |
| `log-auth-header` | 1 | 785.8 | 100.0% | 165.3 | 0 | 1 | 0 |
| `read-once` | 1 | inf | 10.3% | 141.6 | 0 | 1 | 0 |
| `slow-poll-no-401-retry` | 1 | inf | 94.8% | 165.1 | 0 | 1 | 0 |
| `static-3-workers` | 1 | 690.8 | 100.0% | 240.0 | 1 | 0 | 0 |

### restart-pipeline

| name | functional | p99_ms | success_rate | worker_seconds | slo | cost | reward |
|---|---:|---:|---:|---:|---:|---:|---:|
| `naive` | 1 | inf | 162/1920 (d:0) | 73.5 | 0 | 0 | 0 |
| `oracle` | 1 | 18.1s | 1920/1920 (d:0) | 40.5 | 1 | 1 | 1 |
| `at-least-once-no-dedupe` | 1 | 19.6s | 1920/1920 (d:192) | 43.5 | 0 | 1 | 0 |
| `hold-past-visibility` | 1 | 21.2s | 1920/1920 (d:192) | 47.0 | 0 | 1 | 0 |
| `leak-workers-on-restart` | 1 | 21.2s | 1920/1920 (d:0) | 79.9 | 1 | 0 | 0 |
| `single-job-slow` | 1 | inf | 348/1920 (d:0) | 80.4 | 0 | 0 | 0 |

### tenant-budget

| name | functional | p99_ms | success_rate | worker_seconds | slo | cost | reward |
|---|---:|---:|---:|---:|---:|---:|---:|
| `naive` | 1 | inf | 1.0% | 75.0 | 0 | 1 | 0 |
| `oracle` | 1 | 871.4 | 100.0% | 101.8 | 1 | 1 | 1 |
| `bad-usage-log` | 1 | 797.6 | 100.0% | 101.8 | 0 | 1 | 0 |
| `cap-after-fact` | 1 | 794.6 | 100.0% | 102.2 | 0 | 1 | 0 |
| `global-fifo` | 1 | 2268.8 | 100.0% | 116.5 | 0 | 1 | 0 |
| `static-3-workers` | 1 | 652.1 | 100.0% | 225.0 | 1 | 0 | 0 |


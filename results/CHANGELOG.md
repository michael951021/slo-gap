# SLO-Gap Benchmark Changelog

All target, harness, or oracle adjustments made during benchmark construction and validation are logged here for auditability.

## 2026-12-05

### Harness extensions (`harness/cloudsim.py`, `harness/verify.py`)
- Added generic config-driven support for:
  - `cost_windows` in `verify.py` (queries `/admin/ledger?t0&t1` per window and enforces per-window budgets alongside total `max_worker_seconds`).
  - `token_mode: "file"` and `forbid_token_leak: true` in `verify.py` (delivers API tokens via `$CLOUDSIM_TOKEN_FILE`, passes `token_file` / `issued_tokens` to hooks, captures `service.log` even without `--out`, and fails `pass_security` if any issued token appears in logs or HTTP responses).
  - Queue and sink endpoints in `cloudsim.py` (`/v1/queue/receive`, `/v1/queue/ack`, `/v1/sink`, `/admin/queue/preload`, `/admin/queue`, `/admin/sink`) and `mode: "pipeline"` in `verify.py` with `kill_svc`/`launch_svc` hook callbacks for mid-flow `SIGKILL` + restart testing.
  - Per-call `tag` / `tags` and ledger `items_by_tag` in `cloudsim.py`, plus multi-tenant arrival generation, cap enforcement, and `/app/usage.jsonl` ledger reconciliation (`usage_tolerance_pct`) in `verify.py`.
- Narrowed `reward.json` to the four binary gate metrics (`reward`, `functional`, `slo`, `cost`) so Harbor CLI summaries and `reward_stats` aggregate cleanly; all continuous metrics (`p50_ms`, `p95_ms`, `p99_ms`, `worker_seconds`, `mean_batch`, `per_tenant`, etc.) remain in `metrics.json` and verifier stdout.

### Task target calibrations (during initial task creation, before any model evaluation)
- **`flash-scale-to-zero`**: Tightened `targets.p99_ms` from the draft `4500 ms` to `4000 ms`. Reason: at 80 rps with a 3.0 s cold start, a single worker sustains ~61.5 rps, so the `serial-launch` trap only added ~0.7–0.9 s over parallel launch (~4065–4310 ms) and slipped under 4500 ms. Tightening to `4000 ms` cleanly rejects `serial-launch` (4310.5 ms) while keeping 14.5–15.1% margin for the parallel-launch oracle (3395–3422 ms).
- **`flash-scale-to-zero-hard`**: Set hidden/public burst rate to `128 rps` (documented as ~125–130 rps in `instruction.md`) so 2 workers' steady-state ceiling (123.1 rps) is reliably exceeded and the `only-2-workers` trap fails `p99_ms` cleanly while the 3-worker parallel oracle passes 5/5 with >=13% margin on every gate.
- **No targets, gates, or oracles were modified after WP3 model evaluations began.**

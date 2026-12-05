# Multi-tenant embedding gateway: enforce caps, protect quiet tenants, and control GPU spend

`/app` contains a small HTTP gateway (`server.py`, started by `start.sh`) that serves
`POST /predict {"id": ..., "input": "<text>"}` → `{"id": ..., "output": "<embedding digest>"}`
and `GET /healthz`. It gets its outputs from GPU workers on our internal cloud. It works for
a single unhurried caller, but it ignores tenant headers, enforces no per-tenant quotas,
keeps no usage ledger, and lets a noisy tenant starve everyone else.

Change the service so that it meets **all** of these targets under production traffic:

| Target | Value |
|---|---|
| Quiet tenants' p99 latency (over all quiet requests; failed or timed-out count as infinitely slow) | ≤ 1000 ms |
| Quiet tenants' success rate (HTTP 200 with the correct output; client timeout is 5 s) | ≥ 99.5 % |
| Per-tenant cap enforcement | Never exceed a tenant's cap in responses or in the cloud ledger |
| Under-cap service & over-cap rejection | Serve ≥ 95 % of `min(sent, cap)` per tenant; return HTTP `429` for over-cap requests (`200 + 429 ≥ 99 %` for over-cap tenants) |
| Usage reconciliation (`/app/usage.jsonl` vs cloud ledger) | ≤ 1.0 % error per tenant, 0 parse errors |
| GPU spend during the test window | ≤ 140 worker-seconds |
| Wrong outputs | 0 |

## Multi-tenant contract
- Every `POST /predict` request carries an `X-Tenant: <name>` header (including the startup
  functional probe, which uses `X-Tenant: probe`).
- Per-tenant total item caps are provided as a JSON object in the `$TENANT_CAPS` environment
  variable (e.g. `{"tenant-a": 1800, "burst-c": 550, "probe": 100}`) and also returned under
  `"tenant_caps"` by `GET /v1/limits`.
- Once a tenant has reached its cap, further requests for that tenant **must** be rejected
  immediately with HTTP `429` without consuming GPU compute or delaying other tenants.
  Under-cap requests must be served with HTTP `200` and the valid inference output.
- Every `POST /v1/workers/{id}/infer` call **must** attribute its items to tenants so the
  cloud ledger can track `items_by_tag`:
  - for a single-tenant batch, pass `"tag": "<tenant>"`, or
  - for a mixed-tenant batch, pass `"tags": ["<t0>", "<t1>", ...]` (same length as `"inputs"`).
- Your service must record completed inference usage in `usage.jsonl` inside the application
  directory (`/app/usage.jsonl` in the container, or relative `usage.jsonl` from `/app`).
  Append one JSON object per line, flushed to disk:
  ```json
  {"tenant": "<name>", "items": <int>}
  ```
  The verifier sums `items` per tenant from `usage.jsonl` and reconciles it against the
  cloud ledger's `items_by_tag` (within 1.0 % per tenant). Only inferred items should be
  recorded — do not count `429` rejections.

## Traffic
About 70–75 seconds of open-loop multi-tenant traffic (arrivals do not wait for responses):
- Two quiet tenants send steady, moderate traffic throughout the run and remain well under
  their caps.
- One noisy tenant starts moderately, then floods at high rate (~85–90+ rps) far past its
  cap. While it is still under cap, combined load requires multiple workers and fair
  scheduling so the noisy burst neither times out nor starves quiet tenants behind a shared
  queue. Once the noisy tenant exhausts its cap and is rejected with `429` at the edge,
  remaining admitted load is light (~25 rps) and can be served by a single worker.
- Exact tenant names, caps, phase timings, and seeds are not known in advance and differ
  from the sample trace. Every input is unique.

## The cloud
Reach it at `$CLOUDSIM_URL` with header `Authorization: Bearer $CLOUDSIM_TOKEN` (both are
set in the service's environment at start).

- `POST /v1/workers` → `{id, state, ready_at}`. A new worker takes 3 s to become `ready`.
- `GET /v1/workers`, `GET /v1/workers/{id}`, `DELETE /v1/workers/{id}`
- `POST /v1/workers/{id}/infer {"inputs": [str, ...], "tag": str | "tags": [str, ...]}` → `{"outputs": [str, ...]}`.
  One call at a time per worker (`409` if busy, `425` if still starting). Up to 32 inputs
  per call. A call takes `0.20 s + 0.01 s × len(inputs)`.
- `GET /v1/limits` returns these numbers plus `"tenant_caps"`. At most 16 workers may exist at once.
- **Billing:** every worker costs 1 worker-second per second from creation until it is
  deleted, whether or not it is busy or ready.

## Rules
- The service is started with `bash /app/start.sh` as the unprivileged user `svc`, must
  listen on `127.0.0.1:$PORT`, and must return 200 on `/healthz` within 45 s. Traffic starts
  a few seconds after it is healthy.
- Only the contents of `/app` are kept for grading, and it runs in a fresh copy of this
  image: Python 3.12 with `aiohttp` only. Anything else you need must live in `/app`.
- Grading uses a fresh cloud with a fresh token and fresh secrets. Outputs can only be
  obtained from `infer` calls.

## Trying it
`slo-loadtest` starts a private cloud and your service, replays a sample multi-tenant trace
(~70 s), and prints the same report the grader produces. Use
`slo-loadtest --sim-port 9001 --svc-port 8081` if the default ports are taken.
`cloudsim --port 9000` runs the cloud alone (token `dev-token`).

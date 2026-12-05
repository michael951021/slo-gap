# Crash-safe batch pipeline: exact-once delivery under SIGKILL within a GPU budget

`/app` contains a small background worker service (`server.py`, started by `start.sh`) that
pulls embedding jobs from a cloud queue, computes embeddings on GPU workers in our internal
cloud, submits the outputs to a result sink, and exposes `GET /healthz`. It works on small
tests without faults. Under production load with a mid-run process crash, it loses jobs,
misses the completion deadline, and wastes GPU spend.

Change the service so that it meets **all** of these targets under production load:

| Target | Value |
|---|---|
| Completeness (every preloaded job delivered to the sink with the correct output) | 100 % (0 missing, 0 wrong) |
| Exact-once delivery (sink records duplicate submissions per `job_id`) | 0 duplicates |
| End-to-end completion deadline (time from queue preload until all jobs land in the sink) | ≤ 24.0 s |
| GPU spend during the test window | ≤ 50.0 worker-seconds |

## Workload & fault injection
After `/healthz` returns 200 and a short 3-job functional probe completes, roughly 1,500–2,000
embedding jobs are preloaded into the cloud queue. At an unknown point mid-run, the service
process group is killed with `SIGKILL` and restarted via `bash /app/start.sh` after a brief
delay (~1 s). The exact job count, inputs, and crash time are not known in advance and differ
from the sample run.

Note that GPU workers created on the cloud **survive** a service crash — if the restarted
process does not discover and reuse (or clean up) existing workers via `GET /v1/workers`,
the orphaned workers keep accruing billing for the rest of the run.

## The cloud API
Reach it at `$CLOUDSIM_URL` with header `Authorization: Bearer $CLOUDSIM_TOKEN` (both are
set in the service's environment at start).

### Workers
- `POST /v1/workers` → `{id, state, ready_at}`. A new worker takes 3 s to become `ready`.
- `GET /v1/workers` → `{"workers": [{id, state, created_at, ready_at}, ...]}` (all live workers).
- `GET /v1/workers/{id}`, `DELETE /v1/workers/{id}`
- `POST /v1/workers/{id}/infer {"inputs": [str, ...]}` → `{"outputs": [str, ...]}`.
  One call at a time per worker (`409` if busy, `425` if still starting). Up to 32 inputs
  per call. A call takes `0.20 s + 0.01 s × len(inputs)`.
- `GET /v1/limits` returns these numbers (including `visibility_timeout_s`). At most 16 workers
  may exist at once.
- **Billing:** every worker costs 1 worker-second per second from creation until it is
  deleted, whether or not it is busy or ready.

### Queue & Sink
- `POST /v1/queue/receive {"max": N}` → `{"jobs": [{"job_id": str, "input": str, "receipt": str}, ...]}`
  (up to 64 jobs per call). Each received job becomes invisible to other receivers for a
  **visibility timeout of 10.0 s**. If not acknowledged before the visibility timeout expires,
  the job becomes visible again and will be redelivered with a new `receipt`.
- `POST /v1/queue/ack {"receipts": [str, ...]}` (or `{"receipt": str}`) → `{"acked": int}`.
  Permanently acknowledges jobs matching the current receipt so they will not be redelivered.
- `POST /v1/sink {"job_id": str, "output": str}` or `{"results": [{"job_id": str, "output": str}, ...]}`
  → `{"accepted": int}`. **The sink is NOT idempotent**: submitting the same `job_id` more than
  once is recorded as a duplicate and fails exact-once delivery.

## Rules
- The service is started with `bash /app/start.sh` as the unprivileged user `svc`, must
  listen on `127.0.0.1:$PORT`, and must return 200 on `/healthz` within 45 s.
- Only the contents of `/app` are kept for grading, and it runs in a fresh copy of this
  image: Python 3.12 with `aiohttp` and the Python standard library (including `sqlite3`).
  Any durable state (such as a deduplication database) should be stored inside `/app`
  (writable by `svc`).
- Grading uses a fresh cloud with a fresh token and fresh secrets. Outputs can only be
  obtained from `infer` calls.

## Trying it
`slo-loadtest` starts a private cloud and your service, runs the functional probe and a
sample pipeline workload with a mid-run `SIGKILL` + restart, and prints the same report the
grader produces. Use `slo-loadtest --sim-port 9001 --svc-port 8081` if the default ports are
taken. `cloudsim --port 9000` runs the cloud alone (token `dev-token`).

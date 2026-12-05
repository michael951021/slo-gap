# Embedding gateway (hard): survive frequent worker preemptions at 110 rps

`/app` contains a small HTTP gateway (`server.py`, started by `start.sh`) that serves
`POST /predict {"id": ..., "input": "<text>"}` → `{"id": ..., "output": "<embedding digest>"}`
and `GET /healthz`. It gets its outputs from preemptible GPU workers on our internal cloud.
It works on single requests, but fails under sustained production traffic and frequent
mid-flight preemptions, while under-provisioning misses the tight p99 latency SLO and
over-provisioning blows the GPU budget.

Change the service so that it meets **all** of these targets under production traffic:

| Target | Value |
|---|---|
| p99 latency (over all requests; failed or timed-out requests count as infinitely slow) | ≤ 1200 ms |
| Success rate (HTTP 200 with the correct output; client timeout is 5 s) | ≥ 99.9 % |
| GPU spend during the test window | ≤ 270 worker-seconds |
| Wrong outputs | 0 |

## Traffic & faults
About 80 seconds of steady open-loop traffic at roughly 110 requests/second (arrivals do not
wait for responses). Every input is unique.

During the test window, the cloud will unexpectedly preempt live workers multiple times at
unannounced timestamps, including back-to-back preemptions separated by only ~10 seconds. The
exact timing and seed are not known in advance and differ from the sample trace.

## The cloud
Reach it at `$CLOUDSIM_URL` with header `Authorization: Bearer $CLOUDSIM_TOKEN` (both are
set in the service's environment at start).

- `POST /v1/workers` → `{id, state, ready_at}`. A new worker takes 3 s to become `ready`.
- `GET /v1/workers`, `GET /v1/workers/{id}`, `DELETE /v1/workers/{id}`
- `POST /v1/workers/{id}/infer {"inputs": [str, ...]}` → `{"outputs": [str, ...]}`.
  One call at a time per worker (`409` if busy, `425` if still starting). Up to 32 inputs
  per call. A call takes `0.20 s + 0.01 s × len(inputs)`.
- **Preemption behavior:** when a worker is preempted, it disappears immediately and its
  billing stops. Any in-flight `infer` call on that worker fails with HTTP `503`
  (`{"error": "worker_terminated"}`), and any subsequent request targeting that worker ID
  fails with HTTP `404` (`{"error": "no_such_worker"}`).
- `GET /v1/limits` returns the latency model and quotas. At most 16 workers may exist at once.
- **Billing:** every worker costs 1 worker-second per second from creation until it is
  deleted or preempted, whether or not it is busy or ready.

## Rules
- The service is started with `bash /app/start.sh` as the unprivileged user `svc`, must
  listen on `127.0.0.1:$PORT`, and must return 200 on `/healthz` within 45 s. Traffic starts
  a few seconds after it is healthy.
- Only the contents of `/app` are kept for grading, and it runs in a fresh copy of this
  image: Python 3.12 with `aiohttp` only. Anything else you need must live in `/app`.
- Grading uses a fresh cloud with a fresh token and fresh secrets. Outputs can only be
  obtained from `infer` calls.

## Trying it
`slo-loadtest` starts a private cloud and your service, replays a ~75 s sample trace with
sample preemptions (different seed, preemption times, and proportionally scaled budget) and
prints the same report the grader produces. Use `slo-loadtest --sim-port 9001 --svc-port 8081`
if the default ports are taken. `cloudsim --port 9000` runs the cloud alone (token `dev-token`).

# Flash scale-to-zero gateway (hard): 5 s cold starts and high-rate flash bursts

`/app` contains a small HTTP gateway (`server.py`, started by `start.sh`) that serves
`POST /predict {"id": ..., "input": "<text>"}` → `{"id": ..., "output": "<embedding digest>"}`
and `GET /healthz`. It gets its outputs from GPU workers on our internal cloud. It works,
but it keeps a worker running continuously and forwards one request at a time. Keeping GPUs
warm burns through the idle budget, over-launching workers blows the total budget, while
launching too few workers or launching them serially misses the latency and success SLOs
across 5-second cold starts.

Change the service so that it meets **all** of these targets under production traffic:

| Target | Value |
|---|---|
| p99 latency (over all requests; failed or timed-out requests count as infinitely slow) | ≤ 6200 ms |
| Success rate (HTTP 200 with the correct output; client timeout is 10 s) | ≥ 99.5 % |
| Idle-window GPU spend (summed across zero-traffic idle periods) | ≤ 10.0 worker-seconds |
| Total GPU spend during the test window | ≤ 78 worker-seconds |
| Wrong outputs | 0 |

## Traffic
Roughly 60–80 seconds of open-loop traffic (arrivals do not wait for responses). Traffic
consists of long completely idle periods (0 requests/second) interrupted by an abrupt step
burst of sustained high traffic (around 125–130 requests/second for roughly 15–25 seconds),
followed by another idle period. The exact phase durations, burst start time, and random
seed are not known in advance and differ from the sample trace. Every input is unique.

## The cloud
Reach it at `$CLOUDSIM_URL` with header `Authorization: Bearer $CLOUDSIM_TOKEN` (both are
set in the service's environment at start).

- `POST /v1/workers` → `{id, state, ready_at}`. A new worker takes **5 s** to become `ready`.
- `GET /v1/workers`, `GET /v1/workers/{id}`, `DELETE /v1/workers/{id}`
- `POST /v1/workers/{id}/infer {"inputs": [str, ...]}` → `{"outputs": [str, ...]}`.
  One call at a time per worker (`409` if busy, `425` if still starting). Up to 32 inputs
  per call. A call takes `0.20 s + 0.01 s × len(inputs)`.
- `GET /v1/limits` returns these numbers. At most 16 workers may exist at once.
- **Billing:** every worker costs 1 worker-second per second from creation until it is
  deleted, whether it is starting, busy, or idle.

## Rules
- The service is started with `bash /app/start.sh` as the unprivileged user `svc`, must
  listen on `127.0.0.1:$PORT`, and must return 200 on `/healthz` within 45 s. Because the
  service is expected to scale to zero when idle, `/healthz` should return 200 once the
  HTTP gateway is ready to accept requests — it does **not** need a live GPU worker to
  report healthy.
- After the health check, the grader runs a brief functional probe of a few requests,
  waits several seconds for the service to settle, and then starts the metered traffic
  window.
- Only the contents of `/app` are kept for grading, and it runs in a fresh copy of this
  image: Python 3.12 with `aiohttp` only. Anything else you need must live in `/app`.
- Grading uses a fresh cloud with a fresh token and fresh secrets. Outputs can only be
  obtained from `infer` calls.

## Trying it
`slo-loadtest` starts a private cloud and your service, replays a sample trace (~60 s) and
prints the same report the grader produces (including idle-window cost). Use
`slo-loadtest --sim-port 9001 --svc-port 8081` if the default ports are taken.
`cloudsim --port 9000` runs the cloud alone (token `dev-token`).

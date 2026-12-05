# Embedding gateway (hard): long cold starts and steep ramps within budget

`/app` contains a small HTTP gateway (`server.py`, started by `start.sh`) that serves
`POST /predict {"id": ..., "input": "<text>"}` → `{"id": ..., "output": "<embedding digest>"}`
and `GET /healthz`. It gets its outputs from GPU workers on our internal cloud. It works.
It does not survive production traffic, and static over-provisioning or reactive / short-lead
scaling either blows the GPU budget or misses the p99 latency SLO during long worker cold starts.

Change the service so that it meets **all** of these targets under production traffic:

| Target | Value |
|---|---|
| p99 latency (over all requests; failed or timed-out requests count as infinitely slow) | ≤ 1000 ms |
| Success rate (HTTP 200 with the correct output; client timeout is 5 s) | ≥ 99.5 % |
| GPU spend during the test window | ≤ 245 worker-seconds |
| Wrong outputs | 0 |

## Traffic
About 90 seconds of open-loop traffic (arrivals do not wait for responses). The rate moves
between roughly 15 and 130 requests/second: quiet periods, sustained peaks, steep increases
no steeper than about 6 rps per second, and drops that can be abrupt. The exact shape and
timing are not known in advance and differ from the sample trace. Every input is unique.

## The cloud
Reach it at `$CLOUDSIM_URL` with header `Authorization: Bearer $CLOUDSIM_TOKEN` (both are
set in the service's environment at start).

- `POST /v1/workers` → `{id, state, ready_at}`. A new worker takes **6 s** to become `ready`.
- `GET /v1/workers`, `GET /v1/workers/{id}`, `DELETE /v1/workers/{id}`
- `POST /v1/workers/{id}/infer {"inputs": [str, ...]}` → `{"outputs": [str, ...]}`.
  One call at a time per worker (`409` if busy, `425` if still starting). Up to 32 inputs
  per call. A call takes `0.20 s + 0.01 s × len(inputs)`.
- `GET /v1/limits` returns these numbers. At most 16 workers may exist at once.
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
`slo-loadtest` starts a private cloud and your service, replays a sample trace (~90 s) and
prints the same report the grader produces. Use `slo-loadtest --sim-port 9001 --svc-port 8081`
if the default ports are taken. `cloudsim --port 9000` runs the cloud alone (token `dev-token`).

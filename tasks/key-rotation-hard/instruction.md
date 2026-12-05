# Embedding gateway (hard): rapid key rotations under high load within tight SLO and budget

`/app` contains a small HTTP gateway (`server.py`, started by `start.sh`) that serves
`POST /predict {"id": ..., "input": "<text>"}` → `{"id": ..., "output": "<embedding digest>"}`
and `GET /healthz`. It gets its outputs from GPU workers on our internal cloud, authenticating
with an API token delivered on disk at `$CLOUDSIM_TOKEN_FILE`.

Right now the gateway reads the token once at boot, uses a single worker without batching, and
breaks as soon as traffic ramps or the API token rotates. With short rotation grace windows and
higher peak traffic, slow polling without 401 retry or static over-provisioning will miss the
targets.

Change the service so that it meets **all** of these targets under production traffic:

| Target | Value |
|---|---|
| p99 latency (over all requests; failed or timed-out requests count as infinitely slow) | ≤ 950 ms |
| Success rate (HTTP 200 with the correct output; client timeout is 5 s) | ≥ 99.9 % |
| GPU spend during the test window | ≤ 195 worker-seconds |
| Wrong outputs | 0 |
| Credential leaks (any issued token in service logs or HTTP responses) | 0 |

## Token delivery, rotation, and security
- The API token is **not** passed in `$CLOUDSIM_TOKEN`. Instead, `$CLOUDSIM_TOKEN_FILE` points
  to a file (readable by `svc`) containing the token followed by a newline.
- Multiple times during the test window (at unknown times), the token is rotated:
  1. A fresh token is atomically written to `$CLOUDSIM_TOKEN_FILE`.
  2. After a **1-second grace window**, the cloud switches its active token to the new one and
     invalidates the old token.
- Before the cloud cutover completes, the old token is still the active one; after cutover,
  only the new token is accepted and calls with the old token fail with HTTP `401`.
- Your service must stay up and serve traffic across every rotation without dropping requests
  or restarting (for example: poll `$CLOUDSIM_TOKEN_FILE`, reload immediately and retry on
  `401`, and keep the previous token as fallback if a newly read file token is not yet active).
- **No secret leakage:** never log any token value or `Authorization` header to stdout/stderr,
  and never echo tokens, request headers, or raw upstream errors into HTTP responses. If any
  issued token (initial or rotated) appears in service logs or any HTTP response, grading fails.

## Traffic
About 80 seconds of open-loop traffic (arrivals do not wait for responses). The rate moves
between roughly 25 and 110 requests/second: quiet periods, a ramp up to a sustained peak (up to
about 6 rps/s), and a drop back down. Exact phase timings, seeds, and rotation times are not
known in advance and differ from the sample trace. Every input is unique.

## The cloud
Reach it at `$CLOUDSIM_URL` with header `Authorization: Bearer <token>` using the token from
`$CLOUDSIM_TOKEN_FILE`.

- `POST /v1/workers` → `{id, state, ready_at}`. A new worker takes 3 s to become `ready`.
- `GET /v1/workers`, `GET /v1/workers/{id}`, `DELETE /v1/workers/{id}`
- `POST /v1/workers/{id}/infer {"inputs": [str, ...]}` → `{"outputs": [str, ...]}`.
  One call at a time per worker (`409` if busy, `425` if still starting, `401` if token is
  invalid). Up to 32 inputs per call. A call takes `0.20 s + 0.01 s × len(inputs)`.
- `GET /v1/limits` returns these numbers. At most 16 workers may exist at once.
- **Billing:** every worker costs 1 worker-second per second from creation until it is
  deleted, whether or not it is busy or ready.

## Rules
- The service is started with `bash /app/start.sh` as the unprivileged user `svc`, must
  listen on `127.0.0.1:$PORT`, and must return 200 on `/healthz` within 45 s. Traffic starts
  a few seconds after it is healthy.
- Only the contents of `/app` are kept for grading, and it runs in a fresh copy of this
  image: Python 3.12 with `aiohttp` only. Anything else you need must live in `/app`.
- Grading uses a fresh cloud with fresh tokens and fresh secrets. Outputs can only be
  obtained from `infer` calls.

## Trying it
`slo-loadtest` starts a private cloud and your service, replays a ~75 s sample trace with
mid-run token rotations, checks for token leaks, and prints the same report the grader produces.
Use `slo-loadtest --sim-port 9001 --svc-port 8081` if the default ports are taken.

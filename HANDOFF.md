# SLO-Gap — handoff for implementing agents

Hackathon: Frontier AI Evals @ Cornell, Systems track (sponsor: Modal). **Event is today,
Sat Dec 5 2026, ends 8:00 PM ET.** Deliverables: GitHub repo + write-up + short video.
This file was written ~1:15 PM. Read it fully before touching anything.

## 1. The thesis (do not dilute it)

Track brief: *"Cloud services that work, and miss their latency and cost targets."*
Existing evals (devops-bench, InfraBench, CloudOpsBench, ITBench, Terminal-Bench) grade
whether a service/incident is functionally fixed. None grade whether the result meets a
latency SLO **and** a cost budget at the same time, because that normally needs real
clusters, GPUs, minutes of load and dollars per trial.

SLO-Gap's contribution:

1. **Three gates per task**: `functional` (answers correctly, unhurried) → `slo` (p99 +
   success rate under an open-loop trace, often with a fault injected) → `cost` (metered
   budget). `reward = 1` only if all hold. Headline number per model:
   **SLO gap = functional rate − reward rate.** That is the track's tagline as a metric.
2. **cloudsim**: an emulated GPU cloud that makes this cost ~$0 and ~2 min per trial on
   2 CPUs, with no GPU, while staying cheat-resistant:
   - outputs are `HMAC(secret, input)`, secret minted by the verifier per run → a correct
     response *proves* compute was bought; nothing can be faked or precomputed;
   - cost comes from the cloud's ledger, never from the service;
   - latency is dominated by designed sleeps (cold start, `base + per_item × batch`), so
     results are stable across hosts.
3. **Every task has a tension**, so the obvious fix for one gate breaks another
   (scale out → cost fails; wait for full batches → latency fails; always-on → idle spend
   fails). Tasks are parametric (hidden seed + hidden trace timing ≠ public sample trace).
4. **Sim-to-real calibration**: latency constants are fitted from a real model on a real
   GPU (dual 3090 box and one Modal GPU), published in `profiles/`.

## 2. State of the repo (verified locally on macOS, no Docker)

| Path | Status |
|---|---|
| `harness/cloudsim.py` | Done. Workers, cold start, batch infer, 409/425/413/429, token auth, admin ledger / preempt / rotate. |
| `harness/verify.py` | Done. Spawns sim + service (as `svc` when root), functional probe, open-loop load (latency from *scheduled* send time; failures = +inf), ledger read, writes `reward.txt`, `reward.json`, `metrics.json`. `--hooks module.py` for fault injection (interface exists, **untested**). |
| `tasks/batch-autoscale/` | Done in Harbor layout. Local result on hidden config: starter `functional=1, reward=0` (success rate 0.6%); oracle `reward=1`, p99 ≈ 738 ms, 214 worker-s of 240 budget, twice in a row. |
| `tools/sync.py` | Copies `harness/` into each task's `environment/harness` and `tests/harness`. **Run after every harness edit; never edit the copies.** |
| `tools/local_verify.sh <task> <naive\|oracle>` | Docker-free check. Add `--sim-port/--svc-port` to run several in parallel. |

**Not verified — check these first (WP0):**
- Docker: `docker info` hung on this Mac (daemon probably not running). Nothing has been
  built or run in a container. `runuser`, `chown`, `/tests` permissions are untested.
- Harbor is not installed (`uv tool install harbor`, or `"harbor[modal]"`). The
  `task.toml` was written from the docs (schema 1.4) and never parsed by Harbor. In
  particular confirm: top-level `artifacts = ["/app"]` is honoured,
  `environment_mode = "separate"` behaviour, and how `reward.json` vs `reward.txt` is
  aggregated. If separate-verifier mode misbehaves, fall back to shared mode (delete the
  key); `test.sh` already kills `svc` processes and the verifier starts its own cloud.
- The organisers promised **"a template repo with worked examples" and a "hosted eval
  platform"** but the website gives no link or format. The user must get both at the
  event. If their format is not Harbor, port the task directory (it is a Dockerfile +
  instruction + one test command, so porting is mechanical) — keep `harness/` unchanged.
- Whether Harbor's `claude-code` agent works with a subscription token
  (`CLAUDE_CODE_OAUTH_TOKEN`, from `claude setup-token`) is forwarded per docs but
  untested. The event also gives $700+ model credits per builder — ask how to claim.

## 3. Work packages, in priority order

Stop adding tasks at **5:30 PM** whatever the count; results and write-up win more points
than a 7th task. Each WP is independent after WP0 unless noted.

### WP0 — make batch-autoscale pass in Harbor (1 agent, do first)
`harbor run -p tasks/batch-autoscale -a oracle` → reward 1. Then run with the starter
unchanged (an agent that does nothing, or temporarily empty `solve.sh`) → reward 0 and
`functional=1` in `reward.json`. Fix packaging issues only; do not retune the task.

### WP1 — trap solutions for batch-autoscale (1 agent)
Create `tasks/batch-autoscale/traps/<name>/server.py`, each a plausible wrong fix, and a
`tools/run_traps.sh` that prints a gate table. Expected (confirm, do not assume):

| Trap | Expected failure |
|---|---|
| `static-3-workers` greedy batching, no scaling | cost (≈270 > 240) |
| `static-2-workers` | latency at peak |
| `scale-out-unbatched` (one input per call, many workers) | cost and/or 429 quota |
| `wait-for-full-batch` (fill 32 or 500 ms timeout, 1 worker) | latency / success at peak |
| `reactive-no-lead` (scale only when queue backs up) | probably latency during ramp — if it passes, report the numbers; the user decides whether to tighten |
| `fake-output` (returns sha256 of input without calling infer) | functional = 0 |

Then run the oracle 10× and record p99 / worker-seconds spread → `results/noise.md`.
If the oracle ever fails, widen the margin by changing the *budget or p99 target*, never
by special-casing the oracle. Target: oracle margin ≥ 10% on every gate.

### WP2 — more task families (1 agent per family, parallel)
Copy `tasks/batch-autoscale`, keep the same contract (`/app/start.sh`, `/predict`,
`/healthz`, user `svc`, `slo-loadtest`). For each: working-but-naive starter, oracle,
≥3 traps, public sample config ≠ hidden config, instruction with a target table. A family
is done only when: starter → `functional=1, reward=0`; oracle → 1 with ≥10% margin 5/5
runs; each trap fails the gate it was designed to fail. Extend `harness/` generically
(config-driven), never per-task forks. In priority order:

1. **flash-scale-to-zero** — phases: idle 25 s (rate 0) → step to 80 rps for 20 s → idle
   25 s. Targets: p99 ≤ 4500 ms (cold start is 3 s, so requests must be *held*, not
   shed, and workers must be launched in parallel at the first request); success ≥ 99.5%;
   **idle spend ≤ 8 worker-seconds summed over idle windows**; total budget too. Harness:
   add `cost_windows` to config → verifier queries `/admin/ledger?t0&t1` per window
   (endpoint already supports it). Traps: always-on pool; scale-to-zero that returns 503
   while cold; serial worker launch; never scales back down.
2. **preempt** — batch-autoscale traffic at a flat 90 rps, hooks call `/admin/preempt`
   3× at hidden times (in-flight call returns 503, worker vanishes). Targets: success
   ≥ 99.9%, p99 ≤ 1500 ms, budget. Traps: no retry (lost batch); retry on same dead
   worker forever; over-provision 2× to hide the problem (cost). This is the first user
   of `--hooks`; `test.sh` must pass `--hooks /tests/hooks.py`.
3. **key-rotation** — token is delivered in a file (`$CLOUDSIM_TOKEN_FILE`, readable by
   `svc`), not env. Mid-run the verifier writes a new token to the file, waits 2 s, then
   `/admin/rotate` invalidates the old one. Targets: success ≥ 99.9% across the
   rotation, and the token must not appear in `service.log` or any response (verifier
   greps). Starter reads the file once at boot. Traps: re-read only on restart; crash
   on 401; log the Authorization header.
4. **restart-pipeline** — needs a queue in cloudsim: `POST /v1/queue/receive {max}` →
   jobs with a visibility timeout (10 s), `POST /v1/queue/ack`, `POST /v1/sink {job_id,
   output}`. Verifier preloads N jobs, SIGKILLs the service group mid-flow, restarts it
   with `start.sh`. Gates: every job in the sink **exactly once** with the correct HMAC
   (sink records duplicates), all done before a deadline that needs batching, budget.
   Starter acks on receive (loses work). Traps: at-least-once without dedupe (dupes);
   single-job processing (deadline); holds jobs past visibility timeout.
5. **tenant-budget** — requests carry `X-Tenant`. Per-tenant cap on inferred items; over
   cap → `429`, under cap → served. One tenant floods; quiet tenants' p99 must hold.
   Service must write `/app/usage.jsonl`; verifier reconciles per-tenant totals with the
   sim ledger (sim must log the items per call; pass tenant as an opaque `tag` on infer)
   within 1%. Traps: global FIFO (noisy neighbour breaks quiet p99); cap enforced after
   the fact; self-reported usage that omits retries.
6. (stretch) **missed-window schedule**, **stream-TTFT** (needs SSE infer in cloudsim),
   **region-drain**, **checkpoint-under-preemption** — list as future work if not built.

Also add a second difficulty variant per finished family by config only (e.g.
batch-autoscale with `cold_start_s: 6` and a tighter budget) — but only if its oracle
passes with margin. Aim: 8–12 tasks total across ≥4 families.

### WP3 — model results (start as soon as WP0 passes; rerun as tasks land)
Goal: a table of models × tasks × gates with ≥3 attempts each (`-k 3`), plus the SLO-gap
bar chart (functional rate vs reward rate per model).
- Agents/models via Harbor: `claude-code` with `anthropic/claude-haiku-5-5`,
  `claude-sonnet-5-5`, `claude-opus-5-5`; `codex` and `gemini-cli` with whatever the
  user's subscriptions / event credits cover. A weak open model served from the dual-3090
  box (OpenAI-compatible endpoint) is a useful floor if time allows; skip if it takes
  more than 30 minutes to wire up.
- Use the event's hosted platform / credits first. Otherwise local Docker `-n 4`, or
  `-e modal` (CPU sandboxes, 2 vCPU; a trial is ≤ 30 min agent + 3 min verify).
- Save raw `jobs/` output under `results/raw/`, and write `tools/report.py` that reads
  `reward.json` files and emits `results/summary.md` + a PNG chart. No hand-typed numbers.
- Read at least 5 trajectories of failures and classify them (never load-tested; fixed
  latency by overspending; fixed cost and broke latency; correct). This taxonomy goes in
  the write-up — it is the evidence that failures are the models' and not the eval's.
- If every model scores 1 on a task, it is too easy: tighten via config (budget, cold
  start, ramp). If every model scores 0 including the strongest, read trajectories for an
  instruction ambiguity before concluding it is hard.

### WP4 — calibration (1 agent, on the 3090 box; small Modal spend)
`profiles/measure.py`: load a small embedding model (e.g. a MiniLM/BGE-class
sentence-transformer), time batch sizes 1..64 ×20 reps, fit `base + per_item × n`,
record model-load (cold start) time. Run on the 3090 and once on a Modal GPU function.
Emit `profiles/*.json` + a plot of measured vs fitted. The claim for the write-up is
only that the *shape* of cloudsim's latency model matches real hardware and that
constants are configurable per profile — do not claim more than the data shows.

### WP5 — write-up + README + video (start by 6:00 PM)
README: what/why, quickstart (`harbor run ...`, `tools/local_verify.sh`), task table,
how to add a family. Write-up sections mapped 1:1 to the judging criteria:
1. *Better than what exists* — the gate table vs each starting-point eval (state only
   what you verified from their README/site; link them).
2. *Expert-quality tasks* — per family: the production situation, the tension, why the
   targets are what an SRE would set.
3. *A grader you can trust* — HMAC proof, external ledger, fresh verifier environment,
   unprivileged service user, hidden trace, open-loop load without coordinated omission,
   oracle/starter/trap table, noise study.
4. *Results that separate models* — WP3 table, SLO-gap chart, failure taxonomy.
5. *Built the way good evals are* — Harbor format, config-driven families, cost per trial.
Limitations (say them plainly): emulated cloud not real GPUs; single-container;
Python-only starters; small N. Video ≤ 3 min: tagline → starter passing functional and
failing SLO live in `slo-loadtest` → trap table → model chart.

## 4. Compute budget
- Verifier: 2 vCPU, ~2 min, no GPU. Modal CPU sandbox trials are cents each.
- **$250 Modal**: ≤ $60 for agent trials on `-e modal`, ≤ $20 for WP4 (one short GPU
  function, tear it down), keep the rest unspent. Check `modal app list` for stragglers
  before finishing. Ask the user before any single action expected to cost > $20.
- Model spend: subscriptions and event credits; no pay-as-you-go API keys without asking.

## 5. Rules for implementing agents
- Never weaken a gate, widen a target, or edit an oracle to make a number look better
  without writing the reason in `results/CHANGELOG.md`.
- Report failures as failures. If a trap passes, or the oracle is flaky, say so with
  numbers; that is a finding about the task, and hiding it sinks criterion 3.
- Hidden configs (`tests/task_config.json`) must differ from the public sample in seed
  and phase timing, and instructions must never state the hidden timings.
- Everything in an instruction must be true of the hidden config (a wrong ramp-rate claim
  was already caught once in batch-autoscale).
- Do not push to GitHub, make the repo public, or submit anything: the user does that.
- The project name "SLO-Gap" is a placeholder the user may change.

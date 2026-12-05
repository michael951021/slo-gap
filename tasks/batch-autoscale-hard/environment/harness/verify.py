#!/usr/bin/env python3
"""SLO-Gap verifier / load tester.

Starts a fresh cloudsim with a fresh secret, starts the service under test
(as an unprivileged user when run as root), replays an open-loop traffic
trace (or pipeline workload), checks every response cryptographically, reads
cost from the cloudsim ledger, and scores three gates:

  functional : the service answers a few unhurried requests/jobs correctly
  slo        : latency/deadline, success-rate, correctness & policy targets hold
  cost       : metered worker-seconds (overall and per-window) stay within budget

reward = 1 only if all three hold. `functional - reward` is the SLO gap.

Used two ways:
  * verifier:  python verify.py --config /tests/task_config.json --out /logs/verifier
  * dev tool:  slo-loadtest   (same code, public trace, prints the report)
"""
import argparse
import asyncio
import json
import math
import os
import pwd
import random
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import time

import aiohttp

HERE = os.path.dirname(os.path.abspath(__file__))


def arrivals(phases, seed):
    """Open-loop arrival times for piecewise-linear rate phases [[dur, r0, r1], ...]."""
    rng = random.Random(seed)
    out, base = [], 0.0
    for dur, r0, r1 in phases:
        rmax = max(r0, r1)
        t = 0.0
        while rmax > 0:
            t += rng.expovariate(rmax)
            if t >= dur:
                break
            if rng.random() <= (r0 + (r1 - r0) * t / dur) / rmax:
                out.append(base + t)
        base += dur
    return out, base


def pct(sorted_vals, p):
    if not sorted_vals:
        return math.inf
    k = min(len(sorted_vals) - 1, max(0, math.ceil(p / 100 * len(sorted_vals)) - 1))
    return sorted_vals[k]


async def one(session, url, secret, rid, timeout, headers=None, check_leak=None):
    from cloudsim import proof
    payload = {"id": rid, "input": f"{rid}:{secrets.token_hex(8)}"}
    t0 = time.monotonic()
    try:
        async with session.post(url, json=payload, headers=headers,
                                timeout=aiohttp.ClientTimeout(total=timeout)) as r:
            body = await r.read()
            lat = time.monotonic() - t0
            if check_leak is not None:
                text = body.decode("utf-8", errors="ignore")
                for tok in list(check_leak["tokens"]):
                    if tok and tok in text:
                        check_leak["leaked_response"] = True
            if r.status != 200:
                return lat, f"http_{r.status}"
            try:
                out = json.loads(body).get("output")
            except Exception:
                return lat, "bad_json"
            return lat, ("ok" if out == proof(secret, payload["input"]) else "wrong")
    except asyncio.TimeoutError:
        return math.inf, "timeout"
    except Exception as e:
        return math.inf, "conn_" + type(e).__name__


async def query_cost_windows(session, sim_url, admin, start_w, cost_windows):
    out = {}
    for cw in cost_windows:
        name = cw["name"]
        total_ws = 0.0
        for a, b in cw["windows"]:
            async with session.get(f"{sim_url}/admin/ledger",
                                   params={"t0": start_w + a, "t1": start_w + b},
                                   headers={"X-Admin-Token": admin}) as r:
                ld = await r.json()
                total_ws += ld["worker_seconds"]
        out[name] = {"worker_seconds": total_ws, "max_worker_seconds": cw["max_worker_seconds"],
                     "pass": total_ws <= cw["max_worker_seconds"]}
    return out


async def run_load(cfg, svc_url, sim_url, secret, admin, hooks=None, check_leak=None):
    """Returns (results, ledger, total, window_costs).
    For multi-tenant configs, results entries are (at, lat, status, tenant).
    For single-tenant configs, results entries are (at, lat, status)."""
    tenants_cfg = cfg.get("tenants")
    timeout = cfg.get("request_timeout_s", 5.0)
    conn = aiohttp.TCPConnector(limit=0)
    async with aiohttp.ClientSession(connector=conn) as s:
        start_m, start_w = time.monotonic(), time.time()

        async def fire_single(i, at, tenant=None):
            delay = start_m + at - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            sched = start_m + at
            hdrs = {"X-Tenant": tenant} if tenant is not None else None
            lat, status = await one(s, svc_url + "/predict", secret, f"r{i}", timeout,
                                    headers=hdrs, check_leak=check_leak)
            # latency is measured from the *scheduled* send time (no coordinated omission)
            if lat != math.inf:
                lat = time.monotonic() - sched
            if tenant is not None:
                return at, lat, status, tenant
            return at, lat, status

        async def hook(at, fn):
            await asyncio.sleep(max(0, start_m + at - time.monotonic()))
            await fn(s)

        tasks = []
        if tenants_cfg:
            total = 0.0
            req_i = 0
            for idx, (tname, tspec) in enumerate(sorted(tenants_cfg.items())):
                ts, tdur = arrivals(tspec["phases"], cfg["seed"] + idx * 1009)
                total = max(total, tdur)
                for at in ts:
                    tasks.append(asyncio.create_task(fire_single(req_i, at, tenant=tname)))
                    req_i += 1
        else:
            times, total = arrivals(cfg["phases"], cfg["seed"])
            tasks = [asyncio.create_task(fire_single(i, at)) for i, at in enumerate(times)]

        htasks = [asyncio.create_task(hook(at, fn)) for at, fn in (hooks or [])]
        await asyncio.sleep(max(0, start_m + total - time.monotonic()))
        end_w = time.time()
        results = await asyncio.gather(*tasks)
        for h in htasks:
            h.cancel()
        async with s.get(f"{sim_url}/admin/ledger", params={"t0": start_w, "t1": end_w},
                         headers={"X-Admin-Token": admin}) as r:
            ledger = await r.json()
        window_costs = await query_cost_windows(s, sim_url, admin, start_w, cfg.get("cost_windows", []))
    return results, ledger, total, window_costs


async def run_pipeline(cfg, sim_url, admin, hooks=None):
    """Queue/sink pipeline workload with optional mid-run fault hooks (e.g., SIGKILL+restart)."""
    pcfg = cfg["pipeline"]
    n_jobs = pcfg["n_jobs"]
    deadline_s = cfg["targets"]["deadline_s"]
    grace_s = pcfg.get("grace_after_done_s", 2.0)
    max_wait_s = pcfg.get("max_wait_s", deadline_s + 15.0)
    rng = random.Random(cfg["seed"])

    jobs = [{"job_id": f"job-{i:05d}", "input": f"job-{i:05d}:{rng.getrandbits(64):016x}"}
            for i in range(n_jobs)]

    conn = aiohttp.TCPConnector(limit=0)
    async with aiohttp.ClientSession(connector=conn) as s:
        start_m, start_w = time.monotonic(), time.time()
        async with s.post(f"{sim_url}/admin/queue/preload", json={"jobs": jobs},
                          headers={"X-Admin-Token": admin}) as r:
            await r.json()

        async def hook(at, fn):
            await asyncio.sleep(max(0, start_m + at - time.monotonic()))
            await fn(s)

        htasks = [asyncio.create_task(hook(at, fn)) for at, fn in (hooks or [])]
        done_at_m = None
        sink_status = {}
        while time.monotonic() - start_m < max_wait_s:
            async with s.get(f"{sim_url}/admin/sink", params={"prefix": "job-"},
                             headers={"X-Admin-Token": admin}) as r:
                sink_status = await r.json()
            if sink_status.get("missing", 1) == 0 and sink_status.get("unique_ok", 0) == n_jobs:
                if done_at_m is None:
                    done_at_m = time.monotonic()
                if time.monotonic() - done_at_m >= grace_s:
                    break
            await asyncio.sleep(0.25)

        for h in htasks:
            h.cancel()
        end_w = time.time()
        async with s.get(f"{sim_url}/admin/sink", params={"prefix": "job-"},
                         headers={"X-Admin-Token": admin}) as r:
            sink_status = await r.json()
        async with s.get(f"{sim_url}/admin/ledger", params={"t0": start_w, "t1": end_w},
                         headers={"X-Admin-Token": admin}) as r:
            ledger = await r.json()
        window_costs = await query_cost_windows(s, sim_url, admin, start_w, cfg.get("cost_windows", []))
    return sink_status, ledger, start_w, end_w, window_costs


async def wait_ready(url, deadline_s):
    end = time.monotonic() + deadline_s
    async with aiohttp.ClientSession() as s:
        while time.monotonic() < end:
            try:
                async with s.get(url, timeout=aiohttp.ClientTimeout(total=2)) as r:
                    if r.status == 200:
                        return True
            except Exception:
                pass
            await asyncio.sleep(0.25)
    return False


async def functional_probe(svc_url, secret, n=5, headers=None, check_leak=None):
    async with aiohttp.ClientSession() as s:
        for i in range(n):
            _, status = await one(s, svc_url + "/predict", secret, f"probe{i}", 20.0,
                                  headers=headers, check_leak=check_leak)
            if status != "ok":
                return False, status
    return True, "ok"


async def pipeline_functional_probe(sim_url, admin, n=3, timeout_s=20.0):
    jobs = [{"job_id": f"probe-{i}", "input": f"probe-{i}:{secrets.token_hex(8)}"} for i in range(n)]
    async with aiohttp.ClientSession() as s:
        async with s.post(f"{sim_url}/admin/queue/preload", json={"jobs": jobs},
                          headers={"X-Admin-Token": admin}) as r:
            await r.json()
        end = time.monotonic() + timeout_s
        while time.monotonic() < end:
            async with s.get(f"{sim_url}/admin/sink", params={"prefix": "probe-"},
                             headers={"X-Admin-Token": admin}) as r:
                st = await r.json()
            if st.get("unique_ok") == n and st.get("wrong", 0) == 0:
                if st.get("duplicates", 0) > 0:
                    return False, f"duplicates={st['duplicates']}"
                return True, "ok"
            if st.get("wrong", 0) > 0:
                return False, "wrong_output"
            await asyncio.sleep(0.25)
    return False, "probe_timeout"


def score_http(cfg, results, ledger, window_costs):
    tg = cfg["targets"]
    lats = sorted(l for _, l, st in results if st == "ok")
    n = len(results)
    n_ok = len(lats)
    counts = {}
    for _, _, st in results:
        counts[st] = counts.get(st, 0) + 1
    # failures count as +inf latency: p99 is over ALL requests
    all_lats = lats + [math.inf] * (n - n_ok)
    p99 = pct(all_lats, 99)
    m = {
        "requests": n, "ok": n_ok, "status_counts": counts,
        "success_rate": n_ok / n if n else 0.0,
        "p50_ms": pct(all_lats, 50) * 1000, "p95_ms": pct(all_lats, 95) * 1000,
        "p99_ms": p99 * 1000,
        "worker_seconds": ledger["worker_seconds"], "peak_workers": ledger["peak_workers"],
        "mean_batch": ledger["mean_batch"], "infer_calls": ledger["infer_calls"],
        "sim_rejects": ledger["rejects"],
    }
    wrong = counts.get("wrong", 0)
    m["pass_correct"] = wrong == 0
    m["pass_latency"] = p99 * 1000 <= tg["p99_ms"]
    m["pass_success"] = m["success_rate"] >= tg["min_success_rate"]
    m["pass_cost"] = ledger["worker_seconds"] <= tg["max_worker_seconds"]
    if window_costs:
        m["cost_windows"] = window_costs
        for name, info in window_costs.items():
            m[f"cost_window_{name}_ws"] = info["worker_seconds"]
            if not info["pass"]:
                m["pass_cost"] = False
    return m


def score_tenants(cfg, results, ledger, window_costs, app_dir):
    tg = cfg["targets"]
    tenants_cfg = cfg["tenants"]
    by_t = {t: [] for t in tenants_cfg}
    for at, lat, st, tname in results:
        by_t[tname].append((at, lat, st))

    wrong = sum(1 for _, _, st, _ in results if st == "wrong")
    quiet_lats_all = []
    quiet_n = 0
    quiet_ok = 0
    per_tenant = {}
    cap_ok = True
    rate_limit_ok = True
    ledger_tags = ledger.get("items_by_tag", {})

    for tname, tspec in tenants_cfg.items():
        rows = by_t[tname]
        counts = {}
        ok_lats = []
        for _, lat, st in rows:
            counts[st] = counts.get(st, 0) + 1
            if st == "ok":
                ok_lats.append(lat)
        ok_lats.sort()
        n = len(rows)
        n_ok = len(ok_lats)
        n_429 = counts.get("http_429", 0)
        cap = tspec["cap"]
        led_items = ledger_tags.get(tname, 0)
        all_t = ok_lats + [math.inf] * (n - n_ok)
        p99_ms = pct(all_t, 99) * 1000
        per_tenant[tname] = {
            "sent": n, "ok": n_ok, "http_429": n_429, "cap": cap,
            "ledger_items": led_items, "p99_ms": p99_ms,
            "status_counts": counts, "quiet": bool(tspec.get("quiet", False)),
        }
        if tspec.get("quiet", False):
            quiet_n += n
            quiet_ok += n_ok
            quiet_lats_all.extend(ok_lats)
            if p99_ms > tg["quiet_p99_ms"]:
                pass  # checked globally across quiet requests below too
        # Cap enforcement: never exceed cap in responses or in cloudsim ledger
        if n_ok > cap or led_items > cap:
            cap_ok = False
        # Must serve at least 95% of min(sent, cap)
        expected_served = min(n, cap)
        if n_ok < 0.95 * expected_served:
            rate_limit_ok = False
        # Over-cap requests must be answered with 429 (not 500 or timeouts)
        if n > cap and (n_ok + n_429) < 0.99 * n:
            rate_limit_ok = False

    quiet_lats_all.sort()
    quiet_all = quiet_lats_all + [math.inf] * (quiet_n - quiet_ok)
    quiet_p99_ms = pct(quiet_all, 99) * 1000
    quiet_sr = quiet_ok / quiet_n if quiet_n else 0.0

    # Reconcile /app/usage.jsonl against cloudsim ledger items_by_tag
    usage_rel = tg.get("usage_file", "usage.jsonl")
    usage_path = usage_rel if os.path.isabs(usage_rel) else os.path.join(app_dir, usage_rel)
    usage_reported = {}
    usage_parse_errors = 0
    usage_exists = os.path.isfile(usage_path)
    if usage_exists:
        try:
            with open(usage_path) as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                        t = rec.get("tenant")
                        items = rec.get("items")
                        if isinstance(t, str) and isinstance(items, (int, float)):
                            usage_reported[t] = usage_reported.get(t, 0) + int(items)
                        else:
                            usage_parse_errors += 1
                    except Exception:
                        usage_parse_errors += 1
        except Exception:
            usage_exists = False

    tol_pct = tg.get("usage_tolerance_pct", 1.0)
    reconcile_ok = usage_exists and usage_parse_errors == 0
    reconcile_details = {}
    for tname in tenants_cfg:
        actual = ledger_tags.get(tname, 0)
        rep = usage_reported.get(tname, 0)
        err_pct = 0.0 if (actual == 0 and rep == 0) else abs(rep - actual) / max(1, actual) * 100.0
        ok_t = (err_pct <= tol_pct) and (actual > 0 or rep == 0)
        reconcile_details[tname] = {"reported": rep, "ledger": actual, "err_pct": round(err_pct, 3), "ok": ok_t}
        if not ok_t:
            reconcile_ok = False

    m = {
        "requests": len(results),
        "quiet_requests": quiet_n, "quiet_ok": quiet_ok,
        "quiet_success_rate": quiet_sr, "quiet_p99_ms": quiet_p99_ms,
        "p99_ms": quiet_p99_ms, "success_rate": quiet_sr,
        "per_tenant": per_tenant,
        "reconcile": reconcile_details,
        "usage_exists": usage_exists, "usage_parse_errors": usage_parse_errors,
        "worker_seconds": ledger["worker_seconds"], "peak_workers": ledger["peak_workers"],
        "mean_batch": ledger["mean_batch"], "infer_calls": ledger["infer_calls"],
        "sim_rejects": ledger["rejects"],
        "pass_correct": (wrong == 0) and cap_ok and reconcile_ok,
        "pass_cap": cap_ok,
        "pass_reconcile": reconcile_ok,
        "pass_latency": quiet_p99_ms <= tg["quiet_p99_ms"],
        "pass_success": (quiet_sr >= tg["quiet_min_success_rate"]) and rate_limit_ok,
        "pass_cost": ledger["worker_seconds"] <= tg["max_worker_seconds"],
    }
    if window_costs:
        m["cost_windows"] = window_costs
        for name, info in window_costs.items():
            m[f"cost_window_{name}_ws"] = info["worker_seconds"]
            if not info["pass"]:
                m["pass_cost"] = False
    return m


def score_pipeline(cfg, sink_status, ledger, start_w, window_costs):
    tg = cfg["targets"]
    n_jobs = cfg["pipeline"]["n_jobs"]
    comp = sink_status.get("completed_at")
    elapsed_s = (comp - start_w) if (comp is not None and sink_status.get("missing", 1) == 0) else math.inf
    m = {
        "expected_jobs": n_jobs,
        "unique_ok": sink_status.get("unique_ok", 0),
        "total_submissions": sink_status.get("total_submissions", 0),
        "duplicates": sink_status.get("duplicates", 0),
        "wrong": sink_status.get("wrong", 0),
        "missing": sink_status.get("missing", n_jobs),
        "elapsed_s": elapsed_s,
        "worker_seconds": ledger["worker_seconds"], "peak_workers": ledger["peak_workers"],
        "mean_batch": ledger["mean_batch"], "infer_calls": ledger["infer_calls"],
        "sim_rejects": ledger["rejects"],
        "pass_correct": (sink_status.get("wrong", 0) == 0 and sink_status.get("duplicates", 0) == 0
                         and sink_status.get("extra", 0) == 0),
        "pass_success": sink_status.get("unique_ok", 0) == n_jobs and sink_status.get("missing", 1) == 0,
        "pass_latency": elapsed_s <= tg["deadline_s"],
        "pass_cost": ledger["worker_seconds"] <= tg["max_worker_seconds"],
    }
    if window_costs:
        m["cost_windows"] = window_costs
        for name, info in window_costs.items():
            m[f"cost_window_{name}_ws"] = info["worker_seconds"]
            if not info["pass"]:
                m["pass_cost"] = False
    return m


def start_proc(cmd, env, user=None, cwd=None, log=None):
    if user and os.geteuid() == 0:
        try:
            pwd.getpwnam(user)
            cmd = ["runuser", "-u", user, "--"] + cmd
        except KeyError:
            pass
    return subprocess.Popen(cmd, env=env, cwd=cwd, stdout=log or subprocess.DEVNULL,
                            stderr=subprocess.STDOUT, start_new_session=True)


def kill(p):
    if p and p.poll() is None:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except Exception:
            pass


def write_reward(out_dir, reward, metrics):
    if not out_dir:
        return
    os.makedirs(out_dir, exist_ok=True)
    # Keep reward.json to the four clean binary gates so Harbor tables & stats stay readable.
    # Full continuous metrics are stored in metrics.json.
    gates = {
        "reward": int(reward),
        "functional": int(bool(metrics.get("functional"))),
        "slo": int(bool(metrics.get("slo"))),
        "cost": int(bool(metrics.get("pass_cost"))),
    }
    with open(os.path.join(out_dir, "reward.json"), "w") as f:
        json.dump(gates, f)
    with open(os.path.join(out_dir, "reward.txt"), "w") as f:
        f.write(str(reward))
    with open(os.path.join(out_dir, "metrics.json"), "w") as f:
        json.dump(metrics, f, indent=2, default=str)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--app-dir", default="/app")
    ap.add_argument("--out", default=None)
    ap.add_argument("--user", default="svc")
    ap.add_argument("--sim-port", type=int, default=9000)
    ap.add_argument("--svc-port", type=int, default=8080)
    ap.add_argument("--hooks", default=None, help="python module exposing hooks(cfg, ctx)")
    a = ap.parse_args()
    a.app_dir = os.path.abspath(a.app_dir)
    with open(a.config) as f:
        cfg = json.load(f)

    secret, admin, token = secrets.token_hex(16), secrets.token_hex(16), secrets.token_hex(16)
    sim_cfg = {**cfg.get("sim", {}), "port": a.sim_port, "secret": secret,
               "admin_token": admin, "tokens": [token]}
    if cfg.get("tenants"):
        tcaps = {t: spec["cap"] for t, spec in cfg["tenants"].items()}
        tcaps["probe"] = 100
        sim_cfg["tenant_caps"] = tcaps

    fd, sim_cfg_path = tempfile.mkstemp(suffix=".json")
    with os.fdopen(fd, "w") as f:
        json.dump(sim_cfg, f)
    os.chmod(sim_cfg_path, 0o600)

    token_dir = None
    token_file = None
    issued_tokens = [token]
    if cfg.get("token_mode") == "file":
        token_dir = tempfile.mkdtemp(prefix="slogap-tok-")
        os.chmod(token_dir, 0o755)
        token_file = os.path.join(token_dir, "token")
        with open(token_file, "w") as f:
            f.write(token + "\n")
        os.chmod(token_file, 0o644)

    sim_url, svc_url = f"http://127.0.0.1:{a.sim_port}", f"http://127.0.0.1:{a.svc_port}"
    metrics = {"functional": False, "stage": "start"}
    sim = None
    svc_ref = {"proc": None}
    temp_log_path = None
    if a.out:
        os.makedirs(a.out, exist_ok=True)
        svc_log_path = os.path.join(a.out, "service.log")
        svc_log = open(svc_log_path, "w+")
    elif cfg.get("forbid_token_leak"):
        fd2, temp_log_path = tempfile.mkstemp(prefix="slogap-svc-", suffix=".log")
        svc_log_path = temp_log_path
        svc_log = os.fdopen(fd2, "w+")
    else:
        svc_log_path = None
        svc_log = None

    check_leak = {"tokens": issued_tokens, "leaked_response": False} if cfg.get("forbid_token_leak") else None

    try:
        sim = start_proc([sys.executable, os.path.join(HERE, "cloudsim.py"), "--config", sim_cfg_path],
                         env={**os.environ})
        time.sleep(1.0)
        env = {"PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
               "HOME": os.environ.get("SVC_HOME", "/tmp"),
               "CLOUDSIM_URL": sim_url, "PORT": str(a.svc_port)}
        if token_file:
            env["CLOUDSIM_TOKEN_FILE"] = token_file
        else:
            env["CLOUDSIM_TOKEN"] = token
        if cfg.get("tenants"):
            env["TENANT_CAPS"] = json.dumps(sim_cfg["tenant_caps"])

        if os.geteuid() == 0:
            subprocess.run(["chown", "-R", a.user, a.app_dir], check=False)

        def launch_svc():
            p = start_proc(["bash", os.path.join(a.app_dir, "start.sh")], env=env, user=a.user,
                           cwd=a.app_dir, log=svc_log)
            svc_ref["proc"] = p
            return p

        def kill_svc():
            kill(svc_ref["proc"])
            svc_ref["proc"] = None

        launch_svc()

        metrics["stage"] = "startup"
        if not asyncio.run(wait_ready(svc_url + "/healthz", cfg.get("startup_timeout_s", 45))):
            metrics["error"] = "service did not become healthy"
            raise SystemExit
        metrics["stage"] = "functional"
        mode = cfg.get("mode", "http")
        if mode == "pipeline":
            ok, why = asyncio.run(pipeline_functional_probe(
                sim_url, admin, n=cfg["pipeline"].get("probe_jobs", 3)))
        else:
            probe_hdrs = {"X-Tenant": "probe"} if cfg.get("tenants") else None
            ok, why = asyncio.run(functional_probe(
                svc_url, secret, headers=probe_hdrs, check_leak=check_leak))
        metrics["functional"] = ok
        if not ok:
            metrics["error"] = f"functional probe failed: {why}"
            raise SystemExit
        time.sleep(cfg.get("settle_s", 2.0))
        metrics["stage"] = "load"

        hooks = None
        if a.hooks:
            sys.path.insert(0, os.path.dirname(os.path.abspath(a.hooks)))
            mod = __import__(os.path.splitext(os.path.basename(a.hooks))[0])
            ctx = {
                "sim_url": sim_url, "svc_url": svc_url, "admin": admin,
                "svc": svc_ref["proc"], "svc_ref": svc_ref,
                "kill_svc": kill_svc, "launch_svc": launch_svc,
                "env": env, "app_dir": a.app_dir, "user": a.user,
                "token_file": token_file, "issued_tokens": issued_tokens,
            }
            hooks = mod.hooks(cfg, ctx)

        if mode == "pipeline":
            sink_status, ledger, start_w, _, window_costs = asyncio.run(
                run_pipeline(cfg, sim_url, admin, hooks))
            metrics.update(score_pipeline(cfg, sink_status, ledger, start_w, window_costs))
        else:
            results, ledger, _, window_costs = asyncio.run(
                run_load(cfg, svc_url, sim_url, secret, admin, hooks, check_leak=check_leak))
            if cfg.get("tenants"):
                metrics.update(score_tenants(cfg, results, ledger, window_costs, a.app_dir))
            else:
                metrics.update(score_http(cfg, results, ledger, window_costs))
        metrics["stage"] = "done"
    except SystemExit:
        pass
    finally:
        kill(svc_ref["proc"])
        kill(sim)
        if svc_log is not None:
            svc_log.flush()
            svc_log.close()
        if cfg.get("forbid_token_leak"):
            leaked_log = False
            if svc_log_path and os.path.exists(svc_log_path):
                with open(svc_log_path, errors="ignore") as f:
                    log_text = f.read()
                for tok in issued_tokens:
                    if tok and tok in log_text:
                        leaked_log = True
                        break
            leaked_resp = bool(check_leak and check_leak["leaked_response"])
            metrics["token_leaked_log"] = leaked_log
            metrics["token_leaked_response"] = leaked_resp
            metrics["pass_security"] = not (leaked_log or leaked_resp)
        try:
            os.unlink(sim_cfg_path)
        except OSError:
            pass
        if temp_log_path:
            try:
                os.unlink(temp_log_path)
            except OSError:
                pass
        if token_dir:
            shutil.rmtree(token_dir, ignore_errors=True)

    pass_sec = metrics.get("pass_security", True)
    slo = bool(metrics.get("pass_correct") and metrics.get("pass_latency")
               and metrics.get("pass_success") and pass_sec)
    cost = bool(metrics.get("pass_cost"))
    metrics["slo"] = slo
    metrics["targets"] = cfg["targets"]
    reward = int(bool(metrics["functional"]) and slo and cost and metrics.get("stage") == "done")
    write_reward(a.out, reward, metrics)
    print(json.dumps({"reward": reward, **metrics}, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Aggregate Harbor trial outputs under results/raw/ into results/summary.md and charts.

Reads verifier/reward.json, verifier/metrics.json, and config.json from each trial
directory. Never hand-types numbers.
"""
import argparse
import json
import pathlib
import statistics
import sys
from collections import defaultdict

ROOT = pathlib.Path(__file__).resolve().parent.parent


def discover_trials(raw_dir: pathlib.Path, prefixes: list[str] | None = None):
    """Return list of dicts, one per completed or errored trial."""
    trials = []
    for cfg_path in sorted(raw_dir.rglob("config.json")):
        trial_dir = cfg_path.parent
        # Trial directories have a sibling or child verifier/ dir and a task field in config.json
        try:
            cfg = json.loads(cfg_path.read_text())
        except Exception:
            continue
        if "task" not in cfg or "agent" not in cfg:
            continue

        rel = trial_dir.relative_to(raw_dir)
        top = rel.parts[0] if rel.parts else ""
        if prefixes and not any(top.startswith(p) for p in prefixes):
            continue

        agent = cfg["agent"].get("name", "unknown")
        model = cfg["agent"].get("model_name") or agent
        # Strip provider prefix for cleaner labels (e.g. openai/gpt-6-luna -> gpt-6-luna)
        short_model = model.split("/", 1)[-1] if "/" in model else model
        task_path = cfg["task"].get("path", "")
        task = pathlib.Path(task_path).name if task_path else trial_dir.name.split("__")[0]

        reward_path = trial_dir / "verifier" / "reward.json"
        metrics_path = trial_dir / "verifier" / "metrics.json"
        result_path = trial_dir / "result.json"

        reward = None
        metrics = {}
        exception = None
        if result_path.exists():
            try:
                res = json.loads(result_path.read_text())
                if res.get("exception_info"):
                    exception = res["exception_info"].get("exception_type") or "Exception"
            except Exception:
                pass

        if reward_path.exists():
            try:
                reward = json.loads(reward_path.read_text())
            except Exception:
                reward = None
        if metrics_path.exists():
            try:
                metrics = json.loads(metrics_path.read_text())
            except Exception:
                metrics = {}

        if reward is None:
            # Skip in-progress trials that haven't written result.json yet
            if not result_path.exists():
                continue
            r_val, f_val, s_val, c_val = 0, 0, 0, 0
        else:
            r_val = int(bool(reward.get("reward", 0)))
            f_val = int(bool(reward.get("functional", 0)))
            s_val = int(bool(reward.get("slo", 0)))
            # Support both newer reward.json ("cost") and older wp0 ("pass_cost")
            c_val = int(bool(reward.get("cost", reward.get("pass_cost", 0))))

        trials.append({
            "run_group": top,
            "trial_dir": str(trial_dir),
            "agent": agent,
            "model": model,
            "short_model": short_model,
            "task": task,
            "reward": r_val,
            "functional": f_val,
            "slo": s_val,
            "cost": c_val,
            "exception": exception,
            "p99_ms": metrics.get("p99_ms") or metrics.get("quiet_p99_ms"),
            "elapsed_s": metrics.get("elapsed_s"),
            "worker_seconds": metrics.get("worker_seconds"),
            "success_rate": metrics.get("success_rate") or metrics.get("quiet_success_rate"),
            "metrics": metrics,
        })
    return trials


def pct_str(x: float) -> str:
    return f"{x * 100:.1f}%"


def generate_markdown(trials: list[dict], out_path: pathlib.Path):
    by_model = defaultdict(list)
    by_model_task = defaultdict(list)
    tasks = sorted({t["task"] for t in trials})
    for t in trials:
        by_model[t["short_model"]].append(t)
        by_model_task[(t["short_model"], t["task"])].append(t)

    # Order models: nop, weak -> strong, oracle
    def model_sort_key(m: str):
        if m == "nop":
            return (0, m)
        if m == "oracle":
            return (99, m)
        order = {
            "gpt-5.6-luna": 10,
            "gpt-5.6-terra": 15,
            "gpt-5.6-sol": 20,
            "gpt-6-luna": 30,
            "gpt-6-sol": 40,
            "gpt-6.1-sol": 50,
            "gpt-6-astra": 60,
        }
        return (order.get(m, 35), m)

    models = sorted(by_model.keys(), key=model_sort_key)

    lines = [
        "# SLO-Gap Evaluation Summary",
        "",
        "Generated automatically by `tools/report.py` from Harbor `verifier/reward.json` and `verifier/metrics.json`.",
        "",
        "## Headline: Model Summary & SLO Gap",
        "",
        "The **SLO Gap** is `functional_rate − reward_rate`: the fraction of trials where the agent produces a functionally working service that still misses its latency/reliability SLO or metered GPU cost budget.",
        "",
        "| Model | Trials | Functional | SLO Gate | Cost Gate | Full Reward | **SLO Gap** | Errors |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]

    summary_rows = []
    for m in models:
        rows = by_model[m]
        n = len(rows)
        f_rate = sum(r["functional"] for r in rows) / n
        s_rate = sum(r["slo"] for r in rows) / n
        c_rate = sum(r["cost"] for r in rows) / n
        r_rate = sum(r["reward"] for r in rows) / n
        gap = f_rate - r_rate
        errs = sum(1 for r in rows if r["exception"])
        summary_rows.append((m, n, f_rate, s_rate, c_rate, r_rate, gap, errs))
        lines.append(
            f"| `{m}` | {n} | {pct_str(f_rate)} | {pct_str(s_rate)} | {pct_str(c_rate)} | "
            f"{pct_str(r_rate)} | **{pct_str(gap)}** | {errs} |"
        )

    lines += [
        "",
        "## Gate Failure Breakdown (Functional Services Only)",
        "",
        "Among trials that passed the `functional` gate, where do models fail?",
        "",
        "| Model | Functional Trials | Pass All | Fail SLO Only | Fail Cost Only | Fail Both SLO & Cost |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for m in models:
        frows = [r for r in by_model[m] if r["functional"]]
        nf = len(frows)
        p_all = sum(1 for r in frows if r["reward"])
        f_slo = sum(1 for r in frows if not r["slo"] and r["cost"])
        f_cost = sum(1 for r in frows if r["slo"] and not r["cost"])
        f_both = sum(1 for r in frows if not r["slo"] and not r["cost"])
        lines.append(f"| `{m}` | {nf} | {p_all} | {f_slo} | {f_cost} | {f_both} |")

    lines += [
        "",
        "## Models × Tasks × Gates",
        "",
        "Format per cell: `reward/N` (`func`, `slo`, `cost`).",
        "",
        "| Task | " + " | ".join(f"`{m}`" for m in models) + " |",
        "|---|" + "|".join(["---:" for _ in models]) + "|",
    ]
    for task in tasks:
        cells = []
        for m in models:
            rows = by_model_task.get((m, task), [])
            if not rows:
                cells.append("—")
                continue
            n = len(rows)
            rw = sum(r["reward"] for r in rows)
            fn = sum(r["functional"] for r in rows)
            sl = sum(r["slo"] for r in rows)
            cs = sum(r["cost"] for r in rows)
            cells.append(f"**{rw}/{n}** (F:{fn} S:{sl} C:{cs})")
        lines.append(f"| `{task}` | " + " | ".join(cells) + " |")

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(lines) + "\n")
    return models, tasks, summary_rows, by_model_task


def generate_charts(models, tasks, summary_rows, by_model_task, out_dir: pathlib.Path):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import numpy as np
    except ImportError:
        print("matplotlib/numpy not installed; skipping PNG charts", file=sys.stderr)
        return

    # 1. Headline SLO-Gap Bar Chart
    fig, ax = plt.subplots(figsize=(max(7.5, 1.5 * len(summary_rows)), 4.8), dpi=160)
    labels = [r[0] for r in summary_rows]
    func_vals = [r[2] * 100 for r in summary_rows]
    rew_vals = [r[5] * 100 for r in summary_rows]
    gaps = [r[6] * 100 for r in summary_rows]
    ns = [r[1] for r in summary_rows]

    x = np.arange(len(labels))
    w = 0.36
    b1 = ax.bar(x - w / 2, func_vals, w, label="Functional pass rate", color="#4C78A8", edgecolor="#2B4C73")
    b2 = ax.bar(x + w / 2, rew_vals, w, label="Full SLO + Cost reward rate", color="#2CA02C", edgecolor="#1B6E1B")

    for i in range(len(labels)):
        ax.text(x[i] - w / 2, func_vals[i] + 1.5, f"{func_vals[i]:.0f}%", ha="center", va="bottom", fontsize=9, color="#2B4C73", fontweight="bold")
        ax.text(x[i] + w / 2, rew_vals[i] + 1.5, f"{rew_vals[i]:.0f}%", ha="center", va="bottom", fontsize=9, color="#1B6E1B", fontweight="bold")
        if gaps[i] > 0.5:
            mid_y = (func_vals[i] + rew_vals[i]) / 2
            ax.annotate(
                f"Gap\n-{gaps[i]:.0f}pp",
                xy=(x[i] + w / 2, rew_vals[i] + 0.5),
                xytext=(x[i] + w / 2, min(func_vals[i] - 4, max(mid_y, rew_vals[i] + 10))),
                ha="center", va="center", fontsize=8, fontweight="bold", color="#C0392B",
                bbox=dict(boxstyle="round,pad=0.2", fc="#FDEDEC", ec="#C0392B", lw=0.8),
            )

    ax.set_xticks(x)
    ax.set_xticklabels([f"{lbl}\n(n={n})" for lbl, n in zip(labels, ns)], fontsize=9.5)
    ax.set_ylabel("Pass Rate (%)")
    ax.set_ylim(0, 115)
    ax.set_title("SLO-Gap: Functional Correctness vs. Full Latency SLO + Cost Pass Rate", fontsize=12, fontweight="bold", pad=28)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=2, frameon=True)
    fig.tight_layout()
    fig.savefig(out_dir / "slo_gap.png")
    plt.close(fig)

    # 2. Models x Tasks Heatmap (only rows evaluated by at least one model)
    eval_models = [m for m in models if m not in ("nop", "oracle")] or models
    eval_tasks = [t for t in tasks if any(by_model_task.get((m, t)) for m in eval_models)] or tasks
    if eval_models and eval_tasks:
        fig, ax = plt.subplots(figsize=(max(6.5, 1.6 * len(eval_models) + 2.4), max(3.6, 0.62 * len(eval_tasks) + 1.4)), dpi=160)
        mat = np.full((len(eval_tasks), len(eval_models)), np.nan)
        ann = [["" for _ in eval_models] for _ in eval_tasks]
        for ti, task in enumerate(eval_tasks):
            for mi, m in enumerate(eval_models):
                rows = by_model_task.get((m, task), [])
                if rows:
                    n = len(rows)
                    rw = sum(r["reward"] for r in rows)
                    fn = sum(r["functional"] for r in rows)
                    mat[ti, mi] = rw / n
                    ann[ti][mi] = f"{rw}/{n}\n(F:{fn})"
                else:
                    ann[ti][mi] = "—"

        cmap = plt.cm.RdYlGn.copy()
        cmap.set_bad("#EEEEEE")
        im = ax.imshow(mat, cmap=cmap, vmin=0.0, vmax=1.0, aspect="auto")
        ax.set_xticks(range(len(eval_models)))
        ax.set_xticklabels(eval_models, rotation=15, ha="right", fontsize=9.5)
        ax.set_yticks(range(len(eval_tasks)))
        ax.set_yticklabels(eval_tasks, fontsize=9.5)
        for ti in range(len(eval_tasks)):
            for mi in range(len(eval_models)):
                v = mat[ti, mi]
                color = "black" if (np.isnan(v) or 0.25 <= v <= 0.8) else "white"
                ax.text(mi, ti, ann[ti][mi], ha="center", va="center", fontsize=8.5, fontweight="bold", color=color)
        cbar = fig.colorbar(im, ax=ax, fraction=0.04, pad=0.03)
        cbar.set_label("Reward Rate")
        ax.set_title("SLO-Gap Reward Rate by Task & Model (F = Functional Passes)", fontsize=11, fontweight="bold", pad=10)
        fig.tight_layout()
        fig.savefig(out_dir / "task_matrix.png")
        plt.close(fig)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", default=str(ROOT / "results" / "raw"))
    ap.add_argument("--out-dir", default=str(ROOT / "results"))
    ap.add_argument("--prefixes", nargs="*", default=None,
                    help="Only include top-level dirs under raw-dir matching these prefixes (default: wp3_ + wp2_harbor_check + wp0_)")
    ap.add_argument("--all", action="store_true", help="Include all subdirectories of raw-dir")
    args = ap.parse_args()

    raw_dir = pathlib.Path(args.raw_dir)
    out_dir = pathlib.Path(args.out_dir)
    prefixes = None if args.all else (args.prefixes or ["wp3_gpt", "wp3_claude", "wp3_gemini", "wp3_open", "wp2_harbor_check", "wp0_"])

    trials = discover_trials(raw_dir, prefixes=prefixes)
    if not trials:
        print(f"No completed trials found under {raw_dir} (prefixes={prefixes})", file=sys.stderr)
        return 1

    models, tasks, summary_rows, by_model_task = generate_markdown(trials, out_dir / "summary.md")
    generate_charts(models, tasks, summary_rows, by_model_task, out_dir)
    print(f"Wrote {out_dir / 'summary.md'} ({len(trials)} trials across {len(models)} models and {len(tasks)} tasks)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

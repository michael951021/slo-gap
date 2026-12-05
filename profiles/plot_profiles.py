#!/usr/bin/env python3
"""Plot measured GPU/cloud batching profiles vs. OLS linear fits `t(n) = base + per_item * n`.

Reads `profiles/*.json` produced by `measure.py` / `modal_measure.py` and renders
`profiles/calibration.png`:
  - Top row: one linear-scale panel per measured hardware profile (mean ± 1σ error
    bars, OLS linear fit, R², fitted constants, max residual, cold start).
  - Bottom-left: normalized latency `t(n) / t(max_n)` across all profiles alongside
    cloudsim's default linear model shape (`0.20 + 0.010 * n`).
  - Bottom-right: amortized per-item latency `t(n) / n` (log scale) showing how
    batching amortizes fixed overhead across hardware tiers.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.gridspec as gridspec
import matplotlib.pyplot as plt
import numpy as np

PROFILES_DIR = Path(__file__).resolve().parent

PALETTE = [
    ("#1f5aa6", "o"),  # deep blue
    ("#d95f02", "s"),  # burnt orange
    ("#1b9e77", "^"),  # teal green
    ("#7570b3", "D"),  # muted purple
    ("#e7298a", "v"),  # magenta
]

PRETTY_LABELS = {
    "rtx3090": "RTX 3090 (CUDA fp32)",
    "rtx3090_fp16": "RTX 3090 (CUDA fp16)",
    "modal_t4": "Modal T4 (CUDA fp32)",
    "modal_l4": "Modal L4 (CUDA fp32)",
    "modal_a10g": "Modal A10G (CUDA fp32)",
    "modal_cpu4": "Modal 4-vCPU (CPU fp32)",
}

# Cloudsim default latency constants from harness/cloudsim.py
CLOUDSIM_DEFAULT_BASE_MS = 200.0
CLOUDSIM_DEFAULT_PER_ITEM_MS = 10.0


def load_profiles(profile_paths: list[Path]) -> list[dict[str, Any]]:
    profiles = []
    for p in profile_paths:
        data = json.loads(p.read_text())
        if "measurements" in data and "infer_base_s" in data:
            profiles.append(data)
    # Order: CUDA GPUs fastest-to-slowest, then CPU profiles
    def sort_key(d: dict[str, Any]) -> tuple[int, float]:
        is_cpu = 1 if "cpu" in d.get("device_label", "").lower() else 0
        return (is_cpu, d["measurements"][-1]["mean_s"])

    profiles.sort(key=sort_key)
    return profiles


def short_name(profile: dict[str, Any]) -> str:
    label = profile.get("device_label", "")
    if label in PRETTY_LABELS:
        return PRETTY_LABELS[label]
    return profile.get("hardware", {}).get("gpu_name", label)


def plot_calibration(profiles: list[dict[str, Any]], output_path: Path) -> None:
    if not profiles:
        raise ValueError("No valid calibration profile JSON files found.")

    plt.rcParams.update(
        {
            "font.family": "sans-serif",
            "font.sans-serif": ["DejaVu Sans", "Helvetica", "Arial"],
            "axes.edgecolor": "#333333",
            "axes.linewidth": 0.9,
            "grid.color": "#e0e0e0",
            "grid.linewidth": 0.7,
        }
    )

    n_prof = len(profiles)
    fig_w = max(12.5, 4.3 * n_prof)
    fig = plt.figure(figsize=(fig_w, 8.8), dpi=200)
    fig.patch.set_facecolor("white")

    outer = gridspec.GridSpec(
        2, 1, height_ratios=[1.05, 1.0], hspace=0.36, left=0.06, right=0.98, top=0.90, bottom=0.125
    )
    top_gs = gridspec.GridSpecFromSubplotSpec(1, n_prof, subplot_spec=outer[0], wspace=0.26)
    bot_gs = gridspec.GridSpecFromSubplotSpec(1, 2, subplot_spec=outer[1], wspace=0.22)

    ax_norm = fig.add_subplot(bot_gs[0, 0])
    ax_amort = fig.add_subplot(bot_gs[0, 1])

    max_bs = max(max(m["batch_size"] for m in p["measurements"]) for p in profiles)
    x_line = np.linspace(1, max_bs, 300)

    for idx, prof in enumerate(profiles):
        ax = fig.add_subplot(top_gs[0, idx])
        color, marker = PALETTE[idx % len(PALETTE)]
        name = short_name(prof)
        meas = prof["measurements"]

        bs = np.array([m["batch_size"] for m in meas], dtype=float)
        means_ms = np.array([m["mean_s"] * 1000.0 for m in meas], dtype=float)
        stds_ms = np.array([m["std_s"] * 1000.0 for m in meas], dtype=float)
        p95_ms = np.array([m["p95_s"] * 1000.0 for m in meas], dtype=float)

        base_ms = prof["infer_base_s"] * 1000.0
        per_item_ms = prof["infer_per_item_s"] * 1000.0
        r2 = prof["r_squared"]
        max_res_ms = prof["max_residual_s"] * 1000.0
        y_fit_ms = base_ms + per_item_ms * x_line

        # Top row panel: individual hardware linear-scale fit
        ax.errorbar(
            bs,
            means_ms,
            yerr=stds_ms,
            fmt=marker,
            color=color,
            markersize=5.6,
            capsize=3.0,
            elinewidth=1.2,
            markeredgecolor="white",
            markeredgewidth=0.6,
            zorder=4,
            label="Measured mean ± 1σ",
        )
        ax.plot(
            x_line,
            y_fit_ms,
            linestyle="--",
            linewidth=1.7,
            color="#222222",
            alpha=0.85,
            zorder=3,
            label="OLS fit: base + per_item·n",
        )
        # Subtle p95 tick markers
        ax.scatter(
            bs,
            p95_ms,
            marker="_",
            s=36,
            color=color,
            alpha=0.65,
            linewidths=1.2,
            zorder=3,
            label="p95",
        )

        ax.set_title(name, fontsize=11, fontweight="bold", pad=8)
        ax.set_xlabel("Batch Size (n)", fontsize=9.5)
        if idx == 0:
            ax.set_ylabel("Batch Latency (ms)", fontsize=9.5)
        ax.set_xlim(0, max_bs + 3)
        y_top = max(float(p95_ms.max()), float(y_fit_ms.max())) * 1.15
        ax.set_ylim(0, y_top)
        ax.set_xticks([1, 8, 16, 24, 32, 48, 64])
        ax.grid(True, linestyle=":", alpha=0.8)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)

        cs = prof.get("cold_start", {})
        cs_s = cs.get("cold_start_s", prof.get("cold_start_s", 0.0))
        extra = prof.get("extra", {})
        if "modal_e2e_cold_start_s" in extra:
            cs_line = f"cold start = {cs_s:.2f}s ({extra['modal_e2e_cold_start_s']:.1f}s w/ boot)"
        else:
            cs_line = f"cold start = {cs_s:.2f}s"

        box_text = (
            f"base     = {base_ms:.2f} ms\n"
            f"per_item = {per_item_ms:.3f} ms/item\n"
            f"R²       = {r2:.4f}\n"
            f"max |r|  = {max_res_ms:.2f} ms\n"
            f"{cs_line}"
        )
        ax.text(
            0.04,
            0.96,
            box_text,
            transform=ax.transAxes,
            fontsize=7.6,
            family="monospace",
            va="top",
            ha="left",
            bbox=dict(boxstyle="round,pad=0.38", facecolor="#f8f9fa", edgecolor="#cccccc", alpha=0.94),
        )
        if idx == 0:
            ax.legend(loc="lower right", frameon=True, framealpha=0.92, fontsize=7.6)

        # Bottom-left: Normalized latency t(n) / t(max_bs)
        t_max = means_ms[-1]
        ax_norm.plot(
            bs,
            means_ms / t_max,
            marker=marker,
            linestyle="-",
            linewidth=1.5,
            markersize=5.2,
            color=color,
            markeredgecolor="white",
            markeredgewidth=0.5,
            label=f"{name} (R²={r2:.4f})",
        )

        # Bottom-right: Amortized latency per item t(n) / n (log scale)
        amort_meas = means_ms / bs
        amort_fit = y_fit_ms / x_line
        ax_amort.scatter(
            bs,
            amort_meas,
            marker=marker,
            s=32,
            color=color,
            edgecolors="white",
            linewidths=0.5,
            zorder=4,
            label=f"{name} → {per_item_ms:.2f} ms/item",
        )
        ax_amort.plot(
            x_line,
            amort_fit,
            linestyle="--",
            linewidth=1.5,
            color=color,
            alpha=0.82,
            zorder=3,
        )

    # Overlay cloudsim default reference shape on bottom panels
    cs_y = CLOUDSIM_DEFAULT_BASE_MS + CLOUDSIM_DEFAULT_PER_ITEM_MS * x_line
    ax_norm.plot(
        x_line,
        cs_y / cs_y[-1],
        linestyle=":",
        linewidth=2.2,
        color="#222222",
        label=f"cloudsim default ({CLOUDSIM_DEFAULT_BASE_MS:.0f} + {CLOUDSIM_DEFAULT_PER_ITEM_MS:.0f}·n ms)",
    )
    ax_amort.plot(
        x_line,
        cs_y / x_line,
        linestyle=":",
        linewidth=2.0,
        color="#222222",
        label=f"cloudsim default → {CLOUDSIM_DEFAULT_PER_ITEM_MS:.0f} ms/item",
    )

    # Style Bottom-Left
    ax_norm.set_title("Normalized Shape Comparison: t(n) / t(64)", fontsize=11, fontweight="bold", pad=8)
    ax_norm.set_xlabel("Batch Size (n)", fontsize=9.5)
    ax_norm.set_ylabel("Normalized Batch Latency  t(n) / t(64)", fontsize=9.5)
    ax_norm.set_xlim(0, max_bs + 3)
    ax_norm.set_ylim(0, 1.08)
    ax_norm.set_xticks([1, 8, 16, 24, 32, 48, 64])
    ax_norm.grid(True, linestyle=":", alpha=0.8)
    ax_norm.spines["top"].set_visible(False)
    ax_norm.spines["right"].set_visible(False)
    ax_norm.legend(loc="lower right", frameon=True, framealpha=0.94, fontsize=8.2)

    # Style Bottom-Right
    ax_amort.set_title("Amortized Latency per Item: t(n) / n (log scale)", fontsize=11, fontweight="bold", pad=8)
    ax_amort.set_xlabel("Batch Size (n)", fontsize=9.5)
    ax_amort.set_ylabel("Latency per Item (ms / item, log)", fontsize=9.5)
    ax_amort.set_yscale("log")
    ax_amort.set_xlim(0, max_bs + 3)
    ax_amort.set_xticks([1, 8, 16, 24, 32, 48, 64])
    ax_amort.grid(True, which="both", linestyle=":", alpha=0.75)
    ax_amort.spines["top"].set_visible(False)
    ax_amort.spines["right"].set_visible(False)
    ax_amort.legend(loc="upper right", frameon=True, framealpha=0.94, fontsize=8.0)

    # Figure header & honest footer
    model_name = profiles[0].get("model_name", "unknown")
    seq_len = profiles[0].get("seq_len", 64)
    reps = profiles[0].get("reps", 20)
    fig.suptitle(
        f"SLO-Gap Sim-to-Real Calibration — {model_name} (seq_len={seq_len} tokens, {reps} reps/batch)",
        fontsize=13.5,
        fontweight="bold",
        y=0.965,
    )
    fig.text(
        0.5,
        0.014,
        "Measured end-to-end worker inference (tokenize + H2D + forward + CLS pool/norm + D2H) with explicit device sync before/after each batch.\n"
        "Takeaway: cloudsim's configurable linear model t(n) = infer_base_s + infer_per_item_s·n matches real hardware batching shape; constants vary by device/precision.",
        ha="center",
        va="bottom",
        fontsize=8.2,
        color="#444444",
    )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=200)
    plt.close(fig)
    print(f"Saved calibration plot to {output_path}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Plot GPU calibration profiles.")
    parser.add_argument(
        "inputs",
        nargs="*",
        help="Profile JSON files (defaults to all profiles/*.json)",
    )
    parser.add_argument(
        "-o",
        "--output",
        default=str(PROFILES_DIR / "calibration.png"),
        help="Output PNG path",
    )
    args = parser.parse_args()

    if args.inputs:
        paths = [Path(p) for p in args.inputs]
    else:
        paths = sorted(PROFILES_DIR.glob("*.json"))

    profiles = load_profiles(paths)
    plot_calibration(profiles, Path(args.output))


if __name__ == "__main__":
    main()

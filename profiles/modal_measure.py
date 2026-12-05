#!/usr/bin/env python3
"""Run SLO-Gap latency calibration on ephemeral Modal containers.

Usage (ephemeral `modal run`, NEVER `modal deploy`):
    modal run profiles/modal_measure.py --targets T4,L4
    modal run profiles/modal_measure.py --targets T4
    modal run profiles/modal_measure.py --targets CPU

Uses `.with_options(gpu=...)` on a single Modal function so selecting `--targets CPU`
works even on free Modal workspaces without a payment method attached, while
`--targets T4,L4` (or `A10G`, `A100`, etc.) runs on Modal GPUs whenever GPU billing
is enabled.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

import modal

DEFAULT_MODEL = "BAAI/bge-small-en-v1.5"
PROFILES_DIR = Path(__file__).resolve().parent

app = modal.App("slogap-gpu-calibration")

image = (
    modal.Image.debian_slim(python_version="3.12")
    .pip_install("torch", "transformers", "huggingface_hub")
    .run_commands(
        f"python3 -c 'from huggingface_hub import snapshot_download; "
        f'snapshot_download("{DEFAULT_MODEL}")\''
    )
    .add_local_file(str(PROFILES_DIR / "measure.py"), "/root/measure.py")
)


@app.function(image=image, timeout=300)
def run_remote_benchmark(
    device_label: str,
    target_spec: str,
    submit_epoch_s: float,
    model_name: str = DEFAULT_MODEL,
    reps: int = 20,
    seq_len: int = 64,
    dtype_name: str = "float32",
) -> dict[str, Any]:
    fn_entry_epoch_s = time.time()
    container_boot_s = max(0.0, fn_entry_epoch_s - submit_epoch_s)

    if "/root" not in sys.path:
        sys.path.insert(0, "/root")
    import measure

    device_type = "cpu" if target_spec.upper() == "CPU" else "cuda"
    profile = measure.run_benchmark(
        model_name=model_name,
        reps=reps,
        seq_len=seq_len,
        dtype_name=dtype_name,
        device_label=device_label,
        device_type=device_type,
        extra_metadata={
            "provider": "modal",
            "modal_target_spec": target_spec,
            "modal_container_boot_s": round(container_boot_s, 4),
            "modal_e2e_cold_start_s": None,
        },
    )
    e2e_cs = container_boot_s + profile["cold_start_s"]
    profile["extra"]["modal_e2e_cold_start_s"] = round(e2e_cs, 4)
    return profile


@app.local_entrypoint()
def main(
    targets: str = "T4,L4",
    model: str = DEFAULT_MODEL,
    reps: int = 20,
    seq_len: int = 64,
    dtype: str = "float32",
    cpu_cores: float = 4.0,
    out_dir: str = str(PROFILES_DIR),
) -> None:
    if str(PROFILES_DIR) not in sys.path:
        sys.path.insert(0, str(PROFILES_DIR))
    import measure

    requested = [t.strip() for t in targets.split(",") if t.strip()]
    out_path_dir = Path(out_dir)
    out_path_dir.mkdir(parents=True, exist_ok=True)

    submit_time = time.time()
    handles = []
    for target in requested:
        upper = target.upper()
        if upper == "CPU":
            label = f"modal_cpu{int(cpu_cores)}"
            fn = run_remote_benchmark.with_options(cpu=cpu_cores)
        else:
            label = f"modal_{target.lower().replace('-', '_')}"
            fn = run_remote_benchmark.with_options(gpu=target)
        handles.append(
            (target, fn.spawn(label, target, submit_time, model, reps, seq_len, dtype))
        )

    for target, handle in handles:
        profile = handle.get()
        dest = out_path_dir / f"{profile['device_label']}.json"
        dest.write_text(json.dumps(profile, indent=2) + "\n")
        print(measure.format_summary(profile))
        extra = profile.get("extra", {})
        print(
            f"Modal container boot: {extra.get('modal_container_boot_s', 0):.2f}s | "
            f"Modal E2E cold start: {extra.get('modal_e2e_cold_start_s', 0):.2f}s"
        )
        print(f"Wrote profile to {dest}\n")

#!/usr/bin/env python3
"""Benchmark a real embedding model on GPU and fit cloudsim's linear latency model.

Measures:
  1. Cold start: loading model weights from local HuggingFace cache onto GPU
     (`model_load_s`) + first inference warmup pass (`warmup_s`).
  2. Batched inference latency for batch sizes [1, 2, 4, 8, 12, 16, 24, 32, 48, 64]
     x 20 repetitions each (with `torch.cuda.synchronize()` before and after
     every timed batch), recording both:
       - End-to-end worker inference (tokenize + H2D + forward + CLS pool/norm + D2H)
       - Pure GPU forward inference (pre-tokenized GPU tensors -> forward + CLS pool/norm)
  3. Ordinary least squares fit of `t(n) = infer_base_s + infer_per_item_s * n`,
     with R^2, RMSE, and max residual.

Outputs a clean JSON profile under `profiles/<device>.json`.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import platform
import socket
import statistics
import time
from pathlib import Path
from typing import Any

DEFAULT_MODEL = "BAAI/bge-small-en-v1.5"
DEFAULT_BATCH_SIZES = [1, 2, 4, 8, 12, 16, 24, 32, 48, 64]
DEFAULT_REPS = 20
DEFAULT_SEQ_LEN = 64

# Representative English sentences (~45-55 words each, consistently filling 64 tokens
# when padded/truncated to fixed length so batch compute is uniform across reps).
SAMPLE_SENTENCES = [
    (
        "Distributed cloud inference services must balance tail latency targets "
        "against strict compute budgets while handling unpredictable bursty traffic "
        "patterns, worker cold starts, dynamic request batching, and occasional "
        "preemption events across heterogeneous GPU fleets in production clusters."
    ),
    (
        "Modern transformer embedding models exhibit fixed kernel launch overhead "
        "for small batches followed by nearly linear compute scaling as batch size "
        "increases up to the hardware saturation point, making dynamic batching "
        "essential for high throughput and cost efficiency."
    ),
    (
        "Open-loop load generators prevent coordinated omission by scheduling "
        "requests according to an independent arrival process and measuring total "
        "response latency from the scheduled send timestamp rather than waiting "
        "for each prior request to complete first."
    ),
    (
        "Autoscaling controllers that react only after request queues have already "
        "accumulated frequently violate p99 latency service level objectives during "
        "rapid traffic ramps whenever container cold start times exceed several "
        "seconds on newly provisioned accelerator instances."
    ),
]


def percentile(values: list[float], p: float) -> float:
    """Linear-interpolated percentile (p in [0, 100]) without requiring numpy."""
    if not values:
        return 0.0
    xs = sorted(values)
    if len(xs) == 1:
        return xs[0]
    k = (len(xs) - 1) * (p / 100.0)
    lo = math.floor(k)
    hi = math.ceil(k)
    if lo == hi:
        return xs[lo]
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def fit_linear_ols(xs: list[float], ys: list[float]) -> dict[str, Any]:
    """Fit y = base + per_item * x via ordinary least squares."""
    n = len(xs)
    if n < 2:
        raise ValueError("Need at least 2 points for linear regression")
    x_bar = sum(xs) / n
    y_bar = sum(ys) / n
    s_xx = sum((x - x_bar) ** 2 for x in xs)
    s_xy = sum((x - x_bar) * (y - y_bar) for x, y in zip(xs, ys))
    slope = s_xy / s_xx if s_xx > 0 else 0.0
    intercept = y_bar - slope * x_bar

    preds = [intercept + slope * x for x in xs]
    residuals = [y - yhat for y, yhat in zip(ys, preds)]
    ss_res = sum(r * r for r in residuals)
    ss_tot = sum((y - y_bar) ** 2 for y in ys)
    r_squared = 1.0 - (ss_res / ss_tot) if ss_tot > 0 else 1.0
    rmse = math.sqrt(ss_res / n)
    max_abs_residual = max(abs(r) for r in residuals)

    return {
        "infer_base_s": intercept,
        "infer_per_item_s": slope,
        "r_squared": r_squared,
        "rmse_s": rmse,
        "max_residual_s": max_abs_residual,
        "predicted_s": preds,
        "residuals_s": residuals,
    }


def _summarize_batch(batch_size: int, samples_s: list[float]) -> dict[str, Any]:
    return {
        "batch_size": batch_size,
        "reps": len(samples_s),
        "mean_s": statistics.mean(samples_s),
        "median_s": statistics.median(samples_s),
        "p95_s": percentile(samples_s, 95.0),
        "std_s": statistics.stdev(samples_s) if len(samples_s) > 1 else 0.0,
        "min_s": min(samples_s),
        "max_s": max(samples_s),
        "samples_s": [round(s, 7) for s in samples_s],
    }


def _detect_apple_chip() -> str:
    try:
        import subprocess

        out = subprocess.check_output(
            ["sysctl", "-n", "machdep.cpu.brand_string"], text=True, stderr=subprocess.DEVNULL
        ).strip()
        if out:
            return out
    except Exception:
        pass
    return "Apple Silicon"


def _detect_cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.lower().startswith("model name"):
                return line.split(":", 1)[1].strip()
    except Exception:
        pass
    return platform.processor() or platform.machine()


def run_benchmark(
    model_name: str = DEFAULT_MODEL,
    batch_sizes: list[int] | None = None,
    reps: int = DEFAULT_REPS,
    seq_len: int = DEFAULT_SEQ_LEN,
    dtype_name: str = "float32",
    device_label: str | None = None,
    device_type: str = "auto",
    cuda_device: int = 0,
    warmup_reps: int = 5,
    extra_metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run cold-start and batched inference benchmark, returning the JSON profile dict."""
    import torch
    import torch.nn.functional as F
    import transformers
    from huggingface_hub import snapshot_download
    from transformers import AutoModel, AutoTokenizer

    if batch_sizes is None:
        batch_sizes = list(DEFAULT_BATCH_SIZES)

    if device_type == "auto":
        if torch.cuda.is_available():
            resolved_backend = "cuda"
        elif getattr(torch.backends, "mps", None) is not None and torch.backends.mps.is_available():
            resolved_backend = "mps"
        else:
            resolved_backend = "cpu"
    else:
        resolved_backend = device_type

    if resolved_backend == "cuda":
        if not torch.cuda.is_available():
            raise RuntimeError("CUDA requested but torch.cuda.is_available() is False")
        device = torch.device(f"cuda:{cuda_device}")
    elif resolved_backend == "mps":
        if not (getattr(torch.backends, "mps", None) is not None and torch.backends.mps.is_available()):
            raise RuntimeError("MPS requested but torch.backends.mps.is_available() is False")
        device = torch.device("mps")
    else:
        device = torch.device("cpu")

    dtype_map = {
        "float32": torch.float32,
        "fp32": torch.float32,
        "float16": torch.float16,
        "fp16": torch.float16,
        "bfloat16": torch.bfloat16,
        "bf16": torch.bfloat16,
    }
    if dtype_name not in dtype_map:
        raise ValueError(f"Unsupported dtype {dtype_name!r}; choose from {list(dtype_map)}")
    dtype = dtype_map[dtype_name]
    if resolved_backend == "cpu" and dtype == torch.float16:
        dtype = torch.float32

    def sync() -> None:
        if resolved_backend == "cuda":
            torch.cuda.synchronize(device)
        elif resolved_backend == "mps":
            torch.mps.synchronize()

    # 0. Ensure weights are present in local HuggingFace cache so `model_load_s`
    # measures disk-to-GPU weight loading without HuggingFace network variance.
    t_dl0 = time.perf_counter()
    local_model_dir = snapshot_download(repo_id=model_name)
    download_s = time.perf_counter() - t_dl0

    # 1. Measure model-load time (tokenizer + weights from local cache -> GPU).
    sync()
    t_load0 = time.perf_counter()
    tokenizer = AutoTokenizer.from_pretrained(local_model_dir, local_files_only=True)
    model = AutoModel.from_pretrained(
        local_model_dir,
        local_files_only=True,
    )
    model.eval()
    model.to(device=device, dtype=dtype)
    sync()
    model_load_s = time.perf_counter() - t_load0

    def encode_texts(texts: list[str]) -> dict[str, torch.Tensor]:
        return tokenizer(
            texts,
            padding="max_length",
            truncation=True,
            max_length=seq_len,
            return_tensors="pt",
        )

    @torch.inference_mode()
    def forward_gpu(inputs_gpu: dict[str, torch.Tensor]) -> torch.Tensor:
        out = model(**inputs_gpu)
        # Standard BGE / BERT CLS pooling + L2 normalization
        emb = out.last_hidden_state[:, 0]
        return F.normalize(emb, p=2, dim=-1)

    # 2. Measure first-inference warmup time (CUDA context + cuBLAS/cuDNN init).
    warmup_texts = [SAMPLE_SENTENCES[0]] * 8
    sync()
    t_warm0 = time.perf_counter()
    warm_enc = encode_texts(warmup_texts)
    warm_gpu = {k: v.to(device, non_blocking=False) for k, v in warm_enc.items()}
    _ = forward_gpu(warm_gpu).cpu()
    sync()
    first_infer_warmup_s = time.perf_counter() - t_warm0

    # Additional steady-state warmup across largest batch size so allocator & kernels settle.
    max_bs = max(batch_sizes)
    settle_texts = [SAMPLE_SENTENCES[i % len(SAMPLE_SENTENCES)] for i in range(max_bs)]
    settle_enc = encode_texts(settle_texts)
    settle_gpu = {k: v.to(device) for k, v in settle_enc.items()}
    for _ in range(warmup_reps):
        sync()
        _ = forward_gpu(settle_gpu).cpu()
        sync()

    # 3. Time batched inference for each batch size x reps.
    #    - `gpu_forward`: pure GPU forward + CLS pooling + L2 norm on pre-tokenized GPU tensors
    #    - `end_to_end`: tokenize + H2D transfer + GPU forward + CLS pool/norm + D2H transfer
    e2e_measurements: list[dict[str, Any]] = []
    gpu_measurements: list[dict[str, Any]] = []

    for bs in batch_sizes:
        batch_texts = [SAMPLE_SENTENCES[i % len(SAMPLE_SENTENCES)] for i in range(bs)]
        pre_enc = encode_texts(batch_texts)
        pre_gpu = {k: v.to(device) for k, v in pre_enc.items()}

        # Mini-warmup at this exact batch shape (2 iterations, untimed)
        for _ in range(2):
            _ = forward_gpu(pre_gpu)
        sync()

        # 3a. Pure GPU forward timing (sync before & after every timed batch)
        gpu_samples: list[float] = []
        for _ in range(reps):
            sync()
            t0 = time.perf_counter()
            _ = forward_gpu(pre_gpu)
            sync()
            gpu_samples.append(time.perf_counter() - t0)
        gpu_measurements.append(_summarize_batch(bs, gpu_samples))

        # 3b. End-to-end worker inference timing (tokenize + H2D + forward + D2H)
        e2e_samples: list[float] = []
        for _ in range(reps):
            sync()
            t0 = time.perf_counter()
            enc = encode_texts(batch_texts)
            gpu_in = {k: v.to(device) for k, v in enc.items()}
            _ = forward_gpu(gpu_in).cpu()
            sync()
            e2e_samples.append(time.perf_counter() - t0)
        e2e_measurements.append(_summarize_batch(bs, e2e_samples))

    # 4. Fit OLS linear model t(n) = infer_base_s + infer_per_item_s * n
    xs = [float(m["batch_size"]) for m in e2e_measurements]
    e2e_means = [m["mean_s"] for m in e2e_measurements]
    gpu_means = [m["mean_s"] for m in gpu_measurements]

    e2e_fit = fit_linear_ols(xs, e2e_means)
    gpu_fit = fit_linear_ols(xs, gpu_means)

    for m, pred, res in zip(e2e_measurements, e2e_fit["predicted_s"], e2e_fit["residuals_s"]):
        m["predicted_s"] = pred
        m["residual_s"] = res

    for m, pred, res in zip(gpu_measurements, gpu_fit["predicted_s"], gpu_fit["residuals_s"]):
        m["predicted_s"] = pred
        m["residual_s"] = res

    # Hardware metadata
    if resolved_backend == "cuda":
        props = torch.cuda.get_device_properties(device)
        gpu_name = props.name
        vram_mib = round(props.total_memory / (1024 * 1024))
        cuda_version = torch.version.cuda
    elif resolved_backend == "mps":
        gpu_name = f"{_detect_apple_chip()} (MPS)"
        vram_mib = 0
        cuda_version = "MPS"
    else:
        gpu_name = f"CPU ({_detect_cpu_model()}, {os.cpu_count()} vCPU)"
        vram_mib = 0
        cuda_version = None

    if device_label is None:
        slug = gpu_name.lower().replace("nvidia ", "").replace("geforce ", "")
        device_label = "".join(c if c.isalnum() else "_" for c in slug).strip("_")

    cold_start_s = model_load_s + first_infer_warmup_s

    profile: dict[str, Any] = {
        "schema_version": 1,
        "device_label": device_label,
        "measured_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "model_name": model_name,
        "dtype": str(dtype).replace("torch.", ""),
        "seq_len": seq_len,
        "batch_sizes": batch_sizes,
        "reps": reps,
        "primary_metric": "end_to_end_worker_infer",
        "hardware": {
            "gpu_name": gpu_name,
            "vram_mib": vram_mib,
            "cuda_version": cuda_version,
            "torch_version": torch.__version__,
            "transformers_version": transformers.__version__,
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
            "hostname": socket.gethostname(),
        },
        "cold_start": {
            "cold_start_s": round(cold_start_s, 6),
            "model_load_s": round(model_load_s, 6),
            "warmup_s": round(first_infer_warmup_s, 6),
            "cache_fetch_s": round(download_s, 6),
        },
        "cold_start_s": round(cold_start_s, 6),
        "infer_base_s": round(e2e_fit["infer_base_s"], 7),
        "infer_per_item_s": round(e2e_fit["infer_per_item_s"], 7),
        "r_squared": round(e2e_fit["r_squared"], 6),
        "rmse_s": round(e2e_fit["rmse_s"], 7),
        "max_residual_s": round(e2e_fit["max_residual_s"], 7),
        "cloudsim_profile": {
            "cold_start_s": round(cold_start_s, 4),
            "infer_base_s": round(e2e_fit["infer_base_s"], 6),
            "infer_per_item_s": round(e2e_fit["infer_per_item_s"], 6),
        },
        "measurements": e2e_measurements,
        "gpu_forward_only": {
            "infer_base_s": round(gpu_fit["infer_base_s"], 7),
            "infer_per_item_s": round(gpu_fit["infer_per_item_s"], 7),
            "r_squared": round(gpu_fit["r_squared"], 6),
            "rmse_s": round(gpu_fit["rmse_s"], 7),
            "max_residual_s": round(gpu_fit["max_residual_s"], 7),
            "measurements": gpu_measurements,
        },
    }
    if extra_metadata:
        profile["extra"] = extra_metadata
    return profile


def format_summary(profile: dict[str, Any]) -> str:
    hw = profile["hardware"]
    cs = profile["cold_start"]
    gpu_only = profile["gpu_forward_only"]
    lines = [
        f"=== Calibration Profile: {profile['device_label']} ===",
        f"GPU:        {hw['gpu_name']} ({hw['vram_mib']} MiB, CUDA {hw['cuda_version']})",
        f"Model:      {profile['model_name']} ({profile['dtype']}, seq_len={profile['seq_len']})",
        f"Cold start: {cs['cold_start_s']:.3f}s "
        f"(load={cs['model_load_s']:.3f}s, warmup={cs['warmup_s']:.3f}s)",
        f"E2E fit:    t(n) = {profile['infer_base_s']*1000:.3f} ms + "
        f"{profile['infer_per_item_s']*1000:.4f} ms * n  "
        f"(R^2={profile['r_squared']:.5f}, max_res={profile['max_residual_s']*1000:.3f} ms)",
        f"GPU-only:   t(n) = {gpu_only['infer_base_s']*1000:.3f} ms + "
        f"{gpu_only['infer_per_item_s']*1000:.4f} ms * n  "
        f"(R^2={gpu_only['r_squared']:.5f}, max_res={gpu_only['max_residual_s']*1000:.3f} ms)",
        "",
        f"{'Batch':>5} | {'E2E Mean':>9} | {'E2E Med':>9} | {'E2E P95':>9} | {'Fit':>9} | {'GPU Mean':>9}",
        "-" * 65,
    ]
    for m, gm in zip(profile["measurements"], gpu_only["measurements"]):
        lines.append(
            f"{m['batch_size']:5d} | "
            f"{m['mean_s']*1000:7.2f}ms | "
            f"{m['median_s']*1000:7.2f}ms | "
            f"{m['p95_s']*1000:7.2f}ms | "
            f"{m['predicted_s']*1000:7.2f}ms | "
            f"{gm['mean_s']*1000:7.2f}ms"
        )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Measure real GPU batching latency profile.")
    parser.add_argument("--model", default=DEFAULT_MODEL, help="HuggingFace model ID")
    parser.add_argument(
        "--batch-sizes",
        type=int,
        nargs="+",
        default=DEFAULT_BATCH_SIZES,
        help="Batch sizes to benchmark",
    )
    parser.add_argument("--reps", type=int, default=DEFAULT_REPS, help="Repetitions per batch size")
    parser.add_argument("--seq-len", type=int, default=DEFAULT_SEQ_LEN, help="Fixed token length")
    parser.add_argument("--dtype", default="float32", choices=["float32", "float16", "bfloat16"])
    parser.add_argument("--device-label", default=None, help="Short device label for output")
    parser.add_argument(
        "--device",
        default="auto",
        choices=["auto", "cuda", "mps", "cpu"],
        help="Execution backend (default: auto)",
    )
    parser.add_argument("--cuda-device", type=int, default=0, help="CUDA device index")
    parser.add_argument("--output", "-o", default=None, help="Output JSON path")
    args = parser.parse_args()

    profile = run_benchmark(
        model_name=args.model,
        batch_sizes=args.batch_sizes,
        reps=args.reps,
        seq_len=args.seq_len,
        dtype_name=args.dtype,
        device_label=args.device_label,
        device_type=args.device,
        cuda_device=args.cuda_device,
    )

    out_path = Path(args.output) if args.output else Path(__file__).parent / f"{profile['device_label']}.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(profile, indent=2) + "\n")
    print(format_summary(profile))
    print(f"\nWrote profile to {out_path}")


if __name__ == "__main__":
    main()

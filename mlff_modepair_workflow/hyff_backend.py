"""ASE adapter for the released HyFF V1.5 materials weights."""

from __future__ import annotations

from pathlib import Path

from .prophet_backend import sha256_file

HYFF_VERSION = "1.5.0"
HYFF_SOURCE_COMMIT = "1dda2f365b10283dadb24752941e601a76778c2b"
HYFF_WEIGHT_SHA256 = {
    "mat-pro": "2b5edbeb455a8e0121c479500c34ab1100b05b417a209b194185b8ba73f61b1b",
    "mat-flash": "ce1f1481eeb35a642e8d48689b83c91a359b607e94758da523365dda036e3881",
}
HYFF_ENERGY_ACCUMULATION = "hyff_v1.5_eager_native"


def hyff_identity(model: str, checkpoint: Path, device: str) -> dict:
    if model not in HYFF_WEIGHT_SHA256 or device not in {"cpu", "cuda"}:
        raise ValueError(f"Unsupported HyFF model or device: {model}, {device}")
    path = Path(checkpoint).expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError(f"HyFF checkpoint is missing: {path}")
    checkpoint_hash = sha256_file(path)
    if checkpoint_hash != HYFF_WEIGHT_SHA256[model]:
        raise ValueError(f"{model} checkpoint SHA256 mismatch: {checkpoint_hash}")
    try:
        import hyff
        import torch
    except ImportError as exc:
        raise RuntimeError(
            "Install the HyFF V1.5 Linux environment in docs/INSTALL.md"
        ) from exc
    if hyff.__version__ != HYFF_VERSION:
        raise RuntimeError(f"HyFF {HYFF_VERSION} is required; found {hyff.__version__}")

    from .advanced_stage1 import _source_tree_sha256

    return {
        "backend": model,
        "checkpoint_sha256": checkpoint_hash,
        "verified_source_tree_sha256": _source_tree_sha256(Path(hyff.__file__).parent),
        "recommended_source_commit": HYFF_SOURCE_COMMIT,
        "hyff_runtime": hyff.__version__,
        "torch_runtime": str(torch.__version__),
        "device": device,
        "engine": "eager",
        "energy_accumulation": HYFF_ENERGY_ACCUMULATION,
    }


def make_hyff_calculator(
    model: str, checkpoint: Path, device: str, *, expected: dict | None = None
):
    identity = hyff_identity(model, checkpoint, device)
    if expected is not None and identity != expected:
        raise ValueError("The installed HyFF runtime or checkpoint changed")
    from hyff import HyFFCalculator

    path = Path(checkpoint).expanduser().resolve()
    calculator = HyFFCalculator(model, weights=path, device=device, engine="eager")
    return calculator, {**identity, "checkpoint": str(path)}

"""Train SketchNet on the QuickDraw rasters, export model.onnx, check it (P1-1).

Recipe from Escgot/Sketch-Classifier: random rotation / zoom / shift augmentation, Adam,
halve the learning rate when validation loss stalls for 2 epochs, stop after 5 epochs without
improvement and keep the best weights. The whole dataset (~470 MB uint8) sits on the GPU and
augmentation runs there, so an epoch takes seconds.

Output (data/runs/<timestamp>/): model.onnx, report.json (accuracies, per-class accuracy,
history), train.log (what it printed), best.pt. The exported ONNX model is evaluated on the
test split with ONNX Runtime and must pass contracts/model.md (model_contract.check_model).

Usage: uv run --group train python train.py [--epochs 30] [--batch 512]
"""

from __future__ import annotations

import argparse
import json
import math
import time
from datetime import datetime
from pathlib import Path

import numpy as np
import onnx
import onnxruntime as ort
import torch
import torch.nn.functional as F
from onnx import helper

from model import ARCHITECTURE, DROPOUT, SketchNet
from model_contract import check_model
from quickdraw_data import DATA_DIR, FRACTIONS, SPLIT_SEED, load_splits

OPSET = 17
IR_VERSION = 8

# Fixed hyperparameters (the command-line ones are in main()). All of them land in
# report.json -> "hyperparameters" and at the top of train.log.
ROTATE_DEG = 15.0  # augmentation: rotation +-degrees
ZOOM = 0.10  # augmentation: scale 1 +- ZOOM
SHIFT = 0.10  # augmentation: shift +- this fraction of the width / height
LR_FACTOR = 0.5  # ReduceLROnPlateau: multiply the learning rate by this...
LR_PATIENCE = 2  # ...after this many epochs without a better validation loss
MIN_LR = 1e-6
EVAL_BATCH = 4096


def augment(x: torch.Tensor, gen: torch.Generator) -> torch.Tensor:
    """Random rotation (ROTATE_DEG), zoom (ZOOM) and shift (SHIFT), applied per image."""
    n = x.shape[0]
    dev = x.device

    def u(lo: float, hi: float) -> torch.Tensor:
        return torch.rand(n, device=dev, generator=gen) * (hi - lo) + lo

    ang = u(-ROTATE_DEG, ROTATE_DEG) * math.pi / 180
    scale = u(1 - ZOOM, 1 + ZOOM)
    t = 2 * SHIFT  # affine_grid units: 2 = the full width
    tx, ty = u(-t, t), u(-t, t)
    cos, sin = torch.cos(ang) / scale, torch.sin(ang) / scale
    theta = torch.stack([torch.stack([cos, -sin, tx], 1), torch.stack([sin, cos, ty], 1)], 1)
    grid = F.affine_grid(theta, list(x.shape), align_corners=False)
    return F.grid_sample(x, grid, align_corners=False, padding_mode="zeros")


def to_input(x_uint8: torch.Tensor) -> torch.Tensor:
    return x_uint8.unsqueeze(1).float() / 255.0  # [N, 1, 28, 28], 0..1, 1 = ink


@torch.no_grad()
def evaluate(model, x, y, batch: int) -> tuple[float, float, np.ndarray]:
    model.eval()
    losses, preds = [], []
    for i in range(0, len(x), batch):
        logits = model(to_input(x[i : i + batch]))
        losses.append(F.cross_entropy(logits, y[i : i + batch], reduction="sum").item())
        preds.append(logits.argmax(1))
    pred = torch.cat(preds)
    return sum(losses) / len(x), (pred == y).float().mean().item(), pred.cpu().numpy()


def export_onnx(model: torch.nn.Module, path: Path, categories: list[str]) -> None:
    model = model.cpu().eval()
    torch.onnx.export(
        model, (torch.zeros(1, 1, 28, 28),), str(path), dynamo=False,
        input_names=["input"], output_names=["logits"], opset_version=OPSET,
        dynamic_axes={"input": {0: "N"}, "logits": {0: "N"}},
    )
    m = onnx.load(str(path))
    m.ir_version = min(m.ir_version, IR_VERSION)
    helper.set_model_props(m, {"categories": "\n".join(categories)})
    m.producer_name = "drawguess-training"
    onnx.checker.check_model(m)
    onnx.save(m, str(path))


def onnx_accuracy(path: Path, x: np.ndarray, y: np.ndarray) -> tuple[float, float, float]:
    """Top-1 and top-3 accuracy of the exported model, and ms per single-image inference."""
    opts = ort.SessionOptions()
    opts.intra_op_num_threads = 1  # as the worker runs it (D12)
    sess = ort.InferenceSession(str(path), opts, providers=["CPUExecutionProvider"])
    top1 = top3 = 0
    for i in range(0, len(x), 1000):
        inp = (x[i : i + 1000, None].astype(np.float32)) / 255.0
        (logits,) = sess.run(["logits"], {"input": inp})
        best3 = np.argsort(-logits, axis=1)[:, :3]
        top1 += int((best3[:, 0] == y[i : i + 1000]).sum())
        top3 += int((best3 == y[i : i + 1000, None]).any(1).sum())
    one = x[:1, None].astype(np.float32) / 255.0
    sess.run(["logits"], {"input": one})
    start = time.perf_counter()
    for _ in range(200):
        sess.run(["logits"], {"input": one})
    ms = (time.perf_counter() - start) / 200 * 1000
    return top1 / len(x), top3 / len(x), ms


def hyperparameters(args: argparse.Namespace, model: torch.nn.Module) -> dict:
    """Every setting that shapes the result: command line, fixed in code, model, data."""
    meta_path = DATA_DIR / "meta.json"
    meta = json.loads(meta_path.read_text()) if meta_path.exists() else {}
    return {
        "command_line": {
            "epochs": args.epochs, "batch": args.batch, "lr": args.lr,
            "patience": args.patience, "seed": args.seed,
        },
        "fixed_in_code": {
            "optimizer": "Adam",
            "loss": "cross_entropy",
            "lr_schedule": {"type": "ReduceLROnPlateau on val_loss", "factor": LR_FACTOR,
                            "patience": LR_PATIENCE, "min_lr": MIN_LR},
            "augmentation": {"rotate_deg": ROTATE_DEG, "zoom": ZOOM, "shift": SHIFT},
            "eval_batch": EVAL_BATCH,
            "onnx": {"opset": OPSET, "ir_version_max": IR_VERSION},
        },
        "model": {"architecture": ARCHITECTURE, "dropout": DROPOUT,
                  "parameters": sum(p.numel() for p in model.parameters())},
        "data": {"split": dict(zip(("train", "val", "test"), FRACTIONS, strict=True)),
                 "split_seed": f"{SPLIT_SEED} + category index",
                 "per_class": meta.get("per_class"), "filter": meta.get("filter"),
                 "stroke_width": meta.get("width"), "source": meta.get("source")},
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--epochs", type=int, default=30)
    p.add_argument("--batch", type=int, default=512)
    p.add_argument("--lr", type=float, default=1e-3)
    p.add_argument("--patience", type=int, default=5)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", type=Path, default=None)
    args = p.parse_args()

    torch.manual_seed(args.seed)
    dev = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    out = args.out or DATA_DIR.parent / "runs" / datetime.now().strftime("%Y%m%d-%H%M%S")
    out.mkdir(parents=True, exist_ok=True)
    logfile = (out / "train.log").open("a", encoding="utf-8")

    def log(msg: str) -> None:  # stdout and <out>/train.log
        print(msg, flush=True)
        logfile.write(msg + "\n")
        logfile.flush()

    categories, splits = load_splits()
    xs = {k: torch.from_numpy(s.x).to(dev) for k, s in splits.items()}
    ys = {k: torch.from_numpy(s.y).to(dev) for k, s in splits.items()}
    log(f"device {dev}; train {len(xs['train'])}, val {len(xs['val'])}, "
        f"test {len(xs['test'])}; {len(categories)} classes; output {out}")

    model = SketchNet(len(categories)).to(dev)
    opt = torch.optim.Adam(model.parameters(), lr=args.lr)
    sched = torch.optim.lr_scheduler.ReduceLROnPlateau(
        opt, factor=LR_FACTOR, patience=LR_PATIENCE, min_lr=MIN_LR
    )
    gen = torch.Generator(device=dev).manual_seed(args.seed)
    hparams = hyperparameters(args, model)
    log("hyperparameters " + json.dumps(hparams))

    best_loss, best_epoch, history = float("inf"), 0, []
    for epoch in range(1, args.epochs + 1):
        model.train()
        start = time.monotonic()
        order = torch.randperm(len(xs["train"]), device=dev, generator=gen)
        total = 0.0
        for i in range(0, len(order), args.batch):
            idx = order[i : i + args.batch]
            x = augment(to_input(xs["train"][idx]), gen)
            loss = F.cross_entropy(model(x), ys["train"][idx])
            opt.zero_grad(set_to_none=True)
            loss.backward()
            opt.step()
            total += loss.item() * len(idx)
        val_loss, val_acc, _ = evaluate(model, xs["val"], ys["val"], EVAL_BATCH)
        sched.step(val_loss)
        lr = opt.param_groups[0]["lr"]
        history.append({"epoch": epoch, "train_loss": total / len(order), "val_loss": val_loss,
                        "val_acc": val_acc, "lr": lr, "seconds": time.monotonic() - start})
        mark = ""
        if val_loss < best_loss:
            best_loss, best_epoch, mark = val_loss, epoch, " *"
            torch.save(model.state_dict(), out / "best.pt")
        log(f"epoch {epoch:2d}  train_loss {total / len(order):.4f}  val_loss {val_loss:.4f}  "
              f"val_acc {val_acc:.4f}  lr {lr:.1e}  {time.monotonic() - start:.0f} s{mark}")
        if epoch - best_epoch >= args.patience:
            log(f"early stop: no improvement since epoch {best_epoch}")
            break

    model.load_state_dict(torch.load(out / "best.pt", map_location=dev))
    test_loss, test_acc, pred = evaluate(model, xs["test"], ys["test"], EVAL_BATCH)
    y_test = splits["test"].y
    per_class = {c: float((pred[y_test == i] == i).mean()) for i, c in enumerate(categories)}

    onnx_path = out / "model.onnx"
    export_onnx(model, onnx_path, categories)
    check_model(onnx_path)
    o_top1, o_top3, ms = onnx_accuracy(onnx_path, splits["test"].x, y_test)

    report = {
        "best_epoch": best_epoch, "test_loss": test_loss, "test_acc_torch": test_acc,
        "test_top1_onnx": o_top1, "test_top3_onnx": o_top3, "onnx_ms_per_image_1thread": ms,
        "onnx_bytes": onnx_path.stat().st_size, "per_class_acc": per_class,
        "hyperparameters": hparams, "history": history,
    }
    (out / "report.json").write_text(json.dumps(report, indent=2) + "\n")

    ranked = sorted(per_class.items(), key=lambda kv: kv[1])
    log(f"\ntest top-1 {o_top1:.4f}  top-3 {o_top3:.4f}  (ONNX Runtime, 1 thread, "
          f"{ms:.2f} ms/image)  model {onnx_path.stat().st_size / 1e6:.2f} MB")
    log("hardest: " + ", ".join(f"{c} {a:.2f}" for c, a in ranked[:5]))
    log("easiest: " + ", ".join(f"{c} {a:.2f}" for c, a in ranked[-5:]))
    log(f"contract check passed; wrote {onnx_path}")


if __name__ == "__main__":
    main()

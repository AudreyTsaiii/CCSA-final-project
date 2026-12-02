# P1-1 training results (2026-12-02)

The 50-category QuickDraw sketch classifier: how the data is split, how big the model is, what the run measured, and how to reproduce it. Run directory: `data/runs/20261202-144457/` (`data/` is git-ignored; its `train.log` is reproduced in §8).

## 1. Summary

| Acceptance (roadmap P1-1) | Required | Result |
|---|---|---|
| Top-1 accuracy | ≥ 80 % | ✅ **95.52 %** (test split) |
| Top-3 accuracy | — | **99.22 %** |
| ONNX file size | < 5 MB | ✅ **2.89 MB** (2,891,729 bytes) |
| `contracts/model.md` test (`check_model`) | pass | ✅ |
| Predictions for 5 sample drawings | a script | ✅ `predict.py` (5/5 correct) |
| Model published as a GitHub release asset | yes | ⏳ not yet |

| Other | Value |
|---|---|
| Inference | **0.83 ms per drawing**, ONNX Runtime, CPU, 1 intra-op thread (the worker's setting, D12) |
| Best epoch | 27 of 30 |
| Test loss | 0.149 |
| PyTorch vs exported ONNX | 95.518 % vs 95.517 % top-1 |

Accuracies are measured on the **exported `model.onnx`** (the file the worker loads) over the **test split**, which training never saw.

## 2. Data

- Source: QuickDraw **simplified** strokes, `https://storage.googleapis.com/quickdraw_dataset/full/simplified/<category>.ndjson` (not the pre-rendered `numpy_bitmap`; see `contracts/model.md`).
- Categories: the 50 lines of `services/ai-inference/categories.txt` (also the game's word list).
- Per category: the first 12,000 drawings in file order with `recognized: true`.
- Rasterized with the shared `drawguess_raster.rasterize` (the worker uses the same function) to uint8 `[12000, 28, 28]`, 255 = ink: `data/raster/<category>.npy`, 449 MB in total. `download.py`, < 1 min.

Split, per category, with a fixed seed (`1234 + category index`), in `quickdraw_data.py`:

| Split | Share | Per category | Total | Used for |
|---|---|---|---|---|
| train | 80 % | 9,600 | **480,000** | fitting |
| validation | 10 % | 1,200 | **60,000** | LR schedule and early stopping, after every epoch |
| test | 10 % | 1,200 | **60,000** | the final numbers, once |
| total | | 12,000 | **600,000** | |

## 3. Model

ResNet-style CNN after [Escgot/Sketch-Classifier](https://github.com/Escgot/Sketch-Classifier) (MIT, Keras), rewritten in PyTorch (`model.py`):

```
input [N, 1, 28, 28], 0..1, 1 = ink
  -> Conv 32 + BN + ReLU
  -> residual block 32
  -> residual block 64 (stride 2)
  -> residual block 64
  -> residual block 128 (stride 2)
  -> residual block 128
  -> global average pooling
  -> Dense 256 + ReLU + Dropout 0.5
  -> Dense 50
output logits [N, 50], no softmax, categories.txt order
```

| | |
|---|---|
| Parameters | 722,066 |
| `model.onnx` | 2.89 MB, opset 17, IR 8, metadata `categories` |
| `best.pt` (PyTorch weights) | 2.92 MB |

Differences from Sketch-Classifier: PyTorch, NCHW input, 50 classes, raw logits out.

## 4. Training setup and hyperparameters

Hardware: NVIDIA RTX 3080 (10 GB); ~23 s per epoch, ~12 min in total. Every run records all of the settings below in `report.json` → `hyperparameters` and on the second line of `train.log`.

**Command line** (`train.py --<name>`, defaults in `main()`):

| Option | This run | Meaning |
|---|---|---|
| `--epochs` | 30 | maximum number of epochs |
| `--batch` | 512 | training batch size |
| `--lr` | 1e-3 | Adam learning rate |
| `--patience` | 5 | early stopping: epochs without a better validation loss; best weights restored |
| `--seed` | 42 | PyTorch and augmentation seed |
| `--out` | `data/runs/<time>` | output directory |

**Fixed in code** (change the constant to change it):

| Setting | Value | Where |
|---|---|---|
| Optimizer / loss | Adam / cross-entropy | `train.py` `main()` |
| LR schedule | ReduceLROnPlateau on validation loss: ×`LR_FACTOR` 0.5 after `LR_PATIENCE` 2 stalled epochs, `MIN_LR` 1e-6 | `train.py` constants |
| Augmentation (on the GPU) | rotation ±`ROTATE_DEG` 15°, zoom ±`ZOOM` 10 %, shift ±`SHIFT` 10 % | `train.py` constants |
| Evaluation batch | `EVAL_BATCH` 4096 | `train.py` constants |
| ONNX export | opset 17, IR ≤ 8 | `train.py` constants |
| Dropout | `DROPOUT` 0.5 | `model.py` |
| Architecture | 32 → 64 → 128 filters (§3) | `model.py` |
| Split | 80 / 10 / 10 %, seed 1234 + category index | `quickdraw_data.py` (`FRACTIONS`, `SPLIT_SEED`) |
| Drawings per category | 12,000 (`download.py --per-class`) | `download.py` |
| Pen width when rasterizing QuickDraw | 4 px on the 512 px canvas (`WIDTH`) | `download.py` |

## 5. Per-class test accuracy

| Category | Acc. | | Category | Acc. | | Category | Acc. |
|---|---|---|---|---|---|---|---|
| moon | **0.831** | | rabbit | 0.956 | | mountain | 0.974 |
| pizza | **0.863** | | light bulb | 0.957 | | flower | 0.976 |
| dog | **0.876** | | snake | 0.958 | | snowman | 0.976 |
| bird | **0.884** | | spider | 0.958 | | star | 0.978 |
| cat | 0.905 | | tree | 0.960 | | book | 0.978 |
| bucket | 0.917 | | scissors | 0.963 | | butterfly | 0.980 |
| truck | 0.918 | | clock | 0.964 | | apple | 0.982 |
| wheel | 0.925 | | table | 0.964 | | rainbow | 0.983 |
| hat | 0.935 | | eye | 0.965 | | ice cream | 0.987 |
| car | 0.938 | | umbrella | 0.965 | | guitar | 0.988 |
| mushroom | 0.939 | | cloud | 0.967 | | bicycle | 0.988 |
| cup | 0.947 | | house | 0.967 | | cake | 0.988 |
| banana | 0.948 | | fish | 0.968 | | ladder | 0.988 |
| shoe | 0.949 | | sword | 0.968 | | camera | 0.990 |
| sun | 0.949 | | airplane | 0.970 | | t-shirt | 0.990 |
| key | 0.954 | | door | 0.970 | | | |
| | | | hamburger | 0.970 | | | |
| | | | smiley face | 0.972 | | | |
| | | | chair | 0.973 | | | |

The hardest classes look like other classes: moon / banana, dog / cat / rabbit, pizza / clock / wheel.

## 6. Reproduce

From `services/ai-inference/training/`; no virtualenv to activate (`uv` uses `training/.venv`).

```bash
uv run python download.py                                     # data, < 1 min, resumable
nvidia-smi                                                    # the GPU is shared: check it is idle
uv run --group train python train.py                          # ~12 min -> data/runs/<time>/
uv run python predict.py data/runs/<time>/model.onnx          # top-3 for 5 test drawings
uv run python model_contract.py data/runs/<time>/model.onnx   # contract check
uv run --group train pytest                                   # all tests, including PyTorch ones
```

`train.py` options: `--epochs`, `--batch`, `--lr`, `--patience`, `--seed`, `--out`. `--epochs 1` gives ~87 % in 23 s. Each run writes `model.onnx`, `best.pt`, `report.json` (per-class accuracy, history) and `train.log`. A rerun differs slightly (GPU nondeterminism) but should land near 95 % and 2.9 MB.

## 7. Environment

| | |
|---|---|
| Python | 3.12.16 (fetched by uv) |
| PyTorch | 2.14.1+cu126 (runs on driver 535 / CUDA 12.2 through minor-version compatibility) |
| ONNX Runtime | 1.32.0 |
| NumPy | 2.5.5 |
| Disk | `training/.venv` ~6.4 GB (mostly PyTorch), `data/raster` 449 MB |

PyTorch is in the optional `train` dependency group: plain `uv run` and CI never install it.

## 8. Training log

```
device cuda; train 480000, val 60000, test 60000; 50 classes; output data/runs/20261202-144457
epoch  1  train_loss 0.8761  val_loss 0.4103  val_acc 0.8746  lr 1.0e-03  23 s *
epoch  2  train_loss 0.3777  val_loss 0.2912  val_acc 0.9107  lr 1.0e-03  23 s *
epoch  3  train_loss 0.3119  val_loss 0.3133  val_acc 0.9051  lr 1.0e-03  23 s
epoch  4  train_loss 0.2796  val_loss 0.2605  val_acc 0.9185  lr 1.0e-03  23 s *
epoch  5  train_loss 0.2592  val_loss 0.2312  val_acc 0.9282  lr 1.0e-03  23 s *
epoch  6  train_loss 0.2423  val_loss 0.2463  val_acc 0.9243  lr 1.0e-03  23 s
epoch  7  train_loss 0.2271  val_loss 0.2333  val_acc 0.9288  lr 1.0e-03  23 s
epoch  8  train_loss 0.2180  val_loss 0.2039  val_acc 0.9368  lr 1.0e-03  23 s *
epoch  9  train_loss 0.2092  val_loss 0.1953  val_acc 0.9398  lr 1.0e-03  23 s *
epoch 10  train_loss 0.2019  val_loss 0.2027  val_acc 0.9358  lr 1.0e-03  23 s
epoch 11  train_loss 0.1947  val_loss 0.1971  val_acc 0.9377  lr 1.0e-03  23 s
epoch 12  train_loss 0.1903  val_loss 0.1882  val_acc 0.9414  lr 1.0e-03  23 s *
epoch 13  train_loss 0.1826  val_loss 0.1836  val_acc 0.9440  lr 1.0e-03  23 s *
epoch 14  train_loss 0.1786  val_loss 0.1728  val_acc 0.9470  lr 1.0e-03  23 s *
epoch 15  train_loss 0.1721  val_loss 0.1784  val_acc 0.9448  lr 1.0e-03  23 s
epoch 16  train_loss 0.1689  val_loss 0.1797  val_acc 0.9449  lr 1.0e-03  23 s
epoch 17  train_loss 0.1656  val_loss 0.1842  val_acc 0.9444  lr 5.0e-04  23 s
epoch 18  train_loss 0.1433  val_loss 0.1557  val_acc 0.9527  lr 5.0e-04  23 s *
epoch 19  train_loss 0.1370  val_loss 0.1633  val_acc 0.9499  lr 5.0e-04  23 s
epoch 20  train_loss 0.1351  val_loss 0.1611  val_acc 0.9505  lr 5.0e-04  23 s
epoch 21  train_loss 0.1321  val_loss 0.1628  val_acc 0.9505  lr 2.5e-04  23 s
epoch 22  train_loss 0.1204  val_loss 0.1548  val_acc 0.9528  lr 2.5e-04  23 s *
epoch 23  train_loss 0.1171  val_loss 0.1548  val_acc 0.9537  lr 2.5e-04  23 s
epoch 24  train_loss 0.1145  val_loss 0.1567  val_acc 0.9536  lr 2.5e-04  23 s
epoch 25  train_loss 0.1145  val_loss 0.1546  val_acc 0.9539  lr 2.5e-04  23 s *
epoch 26  train_loss 0.1133  val_loss 0.1573  val_acc 0.9536  lr 2.5e-04  23 s
epoch 27  train_loss 0.1118  val_loss 0.1545  val_acc 0.9539  lr 2.5e-04  23 s *
epoch 28  train_loss 0.1100  val_loss 0.1575  val_acc 0.9539  lr 2.5e-04  23 s
epoch 29  train_loss 0.1091  val_loss 0.1548  val_acc 0.9544  lr 2.5e-04  23 s
epoch 30  train_loss 0.1073  val_loss 0.1590  val_acc 0.9535  lr 1.3e-04  23 s
test top-1 0.9552  top-3 0.9922  (ONNX Runtime, 1 thread, 0.83 ms/image)  model 2.89 MB
hardest: moon 0.83, pizza 0.86, dog 0.88, bird 0.88, cat 0.91
easiest: bicycle 0.99, cake 0.99, ladder 0.99, camera 0.99, t-shirt 0.99
contract check passed; wrote data/runs/20261202-144457/model.onnx
```

`*` marks a new best validation loss (weights saved). The learning rate halved after epochs 17, 21 and 30; epoch 27 is the exported model.

## 9. Caveats

- **95.5 % is on QuickDraw drawings.** In the game several players draw together with a mouse; accuracy there may be lower. Check at IC1.
- The data is the first 12,000 recognized drawings of each file, not a random sample, so it may lean towards some countries or periods. Switch to random sampling if game accuracy falls short.
- Stroke width: the rasterizer clamps it to 1.5–3 px on the 28 px grid. `contracts/model.md` only says the width is scaled; proposed for the contract in review.
- `model.onnx` is not yet a release asset; P1-1 stays unticked until it is.

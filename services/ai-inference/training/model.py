"""Small ResNet-style CNN for 28x28 sketches (P1-1).

Architecture follows Escgot/Sketch-Classifier (MIT, Keras): a 32-filter stem, residual blocks
32 -> 64 (stride 2) -> 64 -> 128 (stride 2) -> 128, global average pooling, Dense 256 + dropout,
then one score per category. Differences: PyTorch, NCHW input, 50 classes, and the last layer
returns raw logits (no softmax), as contracts/model.md requires.
"""

from __future__ import annotations

import torch
from torch import nn

DROPOUT = 0.5
ARCHITECTURE = "stem 32, residual 32, 64/2, 64, 128/2, 128, GAP, dense 256, dropout, dense N"


class ResidualBlock(nn.Module):
    def __init__(self, cin: int, cout: int, stride: int = 1) -> None:
        super().__init__()
        self.body = nn.Sequential(
            nn.Conv2d(cin, cout, 3, stride, 1, bias=False),
            nn.BatchNorm2d(cout),
            nn.ReLU(inplace=True),
            nn.Conv2d(cout, cout, 3, 1, 1, bias=False),
            nn.BatchNorm2d(cout),
        )
        self.shortcut: nn.Module = nn.Identity()
        if stride != 1 or cin != cout:
            self.shortcut = nn.Sequential(
                nn.Conv2d(cin, cout, 1, stride, bias=False), nn.BatchNorm2d(cout)
            )
        self.relu = nn.ReLU(inplace=True)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return self.relu(self.body(x) + self.shortcut(x))


class SketchNet(nn.Module):
    def __init__(self, num_classes: int = 50) -> None:
        super().__init__()
        self.features = nn.Sequential(
            nn.Conv2d(1, 32, 3, 1, 1, bias=False),
            nn.BatchNorm2d(32),
            nn.ReLU(inplace=True),
            ResidualBlock(32, 32),
            ResidualBlock(32, 64, stride=2),
            ResidualBlock(64, 64),
            ResidualBlock(64, 128, stride=2),
            ResidualBlock(128, 128),
            nn.AdaptiveAvgPool2d(1),
            nn.Flatten(),
        )
        self.head = nn.Sequential(
            nn.Linear(128, 256),
            nn.ReLU(inplace=True),
            nn.Dropout(DROPOUT),
            nn.Linear(256, num_classes),
        )

    def forward(self, x: torch.Tensor) -> torch.Tensor:  # x: [N, 1, 28, 28], 0..1
        return self.head(self.features(x))

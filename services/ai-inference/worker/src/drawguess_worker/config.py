"""Configuration from the environment only (contracts/services.md)."""

from __future__ import annotations

import os
import socket
from dataclasses import dataclass
from pathlib import Path

# services/ai-inference/categories.txt when run from the repo; the image sets CATEGORIES_PATH.
_REPO_CATEGORIES = Path(__file__).resolve().parents[3] / "categories.txt"


@dataclass(frozen=True)
class Config:
    redis_url: str = "redis://127.0.0.1:16379"  # R3: never the default 6379 locally
    model_path: str = "/app/model/model.onnx"
    categories_path: str = str(_REPO_CATEGORIES)
    port: int = 8080
    pod: str = socket.gethostname()
    component: str = "ai-inference"
    version: str = "dev"
    log_level: str = "info"
    intra_op_threads: int = 1  # D12: one core per replica, throughput grows with replicas
    stream: str = "ai:snapshots"
    group: str = "ai-workers"
    block_ms: int = 1000
    heartbeat_s: float = 1.0
    queue_metric_s: float = 2.0
    # Recovery (P2-5b, D10): entries another worker read but did not XACK for claim_idle_ms
    # (it crashed or hangs) are taken over; one delivered more than max_deliveries times is
    # dead-lettered to dead_stream instead of being run again.
    claim_idle_ms: int = 3000
    claim_interval_s: float = 0.25
    max_deliveries: int = 2
    dead_stream: str = "ai:dead"
    # Fault injection for the P2-5b acceptance only (never set in the chart's values): a worker
    # that gets a snapshot of this room exits at once, before XACK, as if the snapshot crashed it.
    fault_crash_room: str = ""

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Config:
        e = os.environ if env is None else env
        d = cls()
        return cls(
            redis_url=e.get("REDIS_URL", d.redis_url),
            model_path=e.get("MODEL_PATH", d.model_path),
            categories_path=e.get("CATEGORIES_PATH", d.categories_path),
            port=int(e.get("PORT", d.port)),
            pod=e.get("POD_NAME", d.pod),
            component=e.get("COMPONENT", d.component),
            version=e.get("VERSION", d.version),
            log_level=e.get("LOG_LEVEL", d.log_level).lower(),
            intra_op_threads=int(e.get("ORT_INTRA_OP_THREADS", d.intra_op_threads)),
            fault_crash_room=e.get("FAULT_CRASH_ROOM", d.fault_crash_room),
        )

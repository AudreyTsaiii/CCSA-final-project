"""I4 metrics for ai-inference (contracts/metrics.json); no labels, never room."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.5, 1, 2.5)


class Metrics:
    def __init__(self, registry: CollectorRegistry | None = None):
        self.registry = registry or CollectorRegistry()
        self.inference = Histogram(
            "drawguess_ai_inference_seconds", "Rasterize + model run per snapshot",
            buckets=BUCKETS, registry=self.registry,
        )
        self.processed = Counter(
            "drawguess_ai_snapshots_processed", "Snapshots processed (XACKed)",
            registry=self.registry,
        )
        self.queue_pending = Gauge(
            "drawguess_ai_queue_pending",
            "Entries pending in ai:snapshots for the ai-workers group",
            registry=self.registry,
        )

"""python -m drawguess_worker: load the model, serve probes, consume until SIGTERM."""

from __future__ import annotations

import asyncio
import signal
import sys

from redis.asyncio import Redis

from .classifier import Classifier, load_categories
from .config import Config
from .log import Logger
from .metrics import Metrics
from .probes import serve
from .worker import Worker


async def _amain(cfg: Config, log: Logger) -> int:
    try:
        classifier = Classifier(
            cfg.model_path, load_categories(cfg.categories_path), cfg.intra_op_threads
        )
    except Exception as e:  # noqa: BLE001 (exit non-zero: Kubernetes restarts and shows why)
        log.error("model load failed", modelPath=cfg.model_path, error=repr(e))
        return 1
    log.info("model loaded", modelPath=cfg.model_path, intraOpThreads=cfg.intra_op_threads)

    metrics = Metrics()
    redis = Redis.from_url(cfg.redis_url, decode_responses=True, socket_timeout=5,
                           socket_connect_timeout=3, health_check_interval=10)
    worker = Worker(cfg, redis, classifier, metrics, log)
    server = serve(cfg.port, lambda: worker.ready, metrics.registry)
    log.info("listening", port=cfg.port)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    try:
        code = await worker.run(stop)
    finally:
        server.shutdown()
        await redis.aclose()
    log.info("stopped", exitCode=code)
    return code


def main() -> None:
    cfg = Config.from_env()
    log = Logger(cfg.pod, cfg.component, cfg.version, cfg.log_level)
    sys.exit(asyncio.run(_amain(cfg, log)))


if __name__ == "__main__":
    main()

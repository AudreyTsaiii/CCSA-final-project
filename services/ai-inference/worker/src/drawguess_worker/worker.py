"""The ai:snapshots consumer (docs/phase-0.5-design.md §3, steps 1-5) and the heartbeat.

Team mode (proto 2): one entry per submission, with the team; the worker reads that team's
canvas and keeps only the strokes drawn before the submission (seq smaller than the entry's).
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError

from .classifier import Classifier
from .config import Config
from .log import Logger
from .metrics import Metrics

LAST_OK = "ai:last_ok"
LAST_OK_TTL_S = 10
ROOM_RE_CHARS = set("abcdefghijklmnopqrstuvwxyz0123456789-")
TEAMS = ("a", "b")


def _room_ok(room: str | None) -> bool:
    return bool(room) and len(room) <= 32 and set(room) <= ROOM_RE_CHARS


def _decimal(v: str | None) -> int | None:
    if v is None or not v.isdigit() or (len(v) > 1 and v[0] == "0"):
        return None
    return int(v)


class Worker:
    def __init__(
        self,
        cfg: Config,
        redis: Redis,
        classifier: Classifier,
        metrics: Metrics,
        log: Logger,
        clock: Callable[[], float] = time.time,
    ):
        self.cfg = cfg
        self.r = redis
        self.classifier = classifier
        self.metrics = metrics
        self.log = log
        self.clock = clock
        self.origin = f"ai-inference/{cfg.pod}"
        self.stopping = False
        self.redis_ok = False
        # One inference thread: the event loop stays free for the heartbeat and Redis (P0-5),
        # and ONNX Runtime uses intra_op_threads cores (D12).
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="onnx")

    @property
    def ready(self) -> bool:
        return self.redis_ok and not self.stopping

    async def ensure_group(self) -> None:
        try:
            await self.r.xgroup_create(self.cfg.stream, self.cfg.group, id="$", mkstream=True)
            self.log.info("consumer group created", stream=self.cfg.stream, group=self.cfg.group)
        except ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise

    async def process(self, entry_id: str, fields: dict[str, str]) -> str:
        """Handle one entry. Returns guessed, stale or bad. Raises on Redis or model errors:
        the entry then stays pending for recovery (P2-5b) and is not XACKed."""
        room, team = fields.get("room"), fields.get("team")
        rnd, seq = _decimal(fields.get("round")), _decimal(fields.get("seq"))
        if not _room_ok(room) or team not in TEAMS or rnd is None or rnd < 1 or not seq:
            self.log.warn("bad snapshot entry, dropped", id=entry_id, fields=fields)
            ok = _room_ok(room) and team in TEAMS
            await self._done(entry_id, room if ok else None, team if ok else None)
            return "bad"
        current = await self.r.hget(f"room:{room}:state", "round")
        if current != str(rnd):
            self.log.debug("stale snapshot, dropped", room=room, team=team, round=rnd,
                           current=current)
            await self._done(entry_id, room, team)
            return "stale"

        raw = await self.r.lrange(f"room:{room}:strokes:{team}", 0, -1)
        strokes = []
        for item in raw:
            try:
                s = json.loads(item)
            except ValueError:
                continue
            # Only what the canvas looked like at the submission: strokes drawn while the AI
            # worked (larger seq) belong to the next submission.
            if (isinstance(s, dict) and isinstance(s.get("points"), list)
                    and isinstance(s.get("seq"), int) and s["seq"] < seq):
                strokes.append(s)

        loop = asyncio.get_running_loop()
        t0 = time.perf_counter()
        guesses = await loop.run_in_executor(self._pool, self.classifier.guess, strokes)
        took = time.perf_counter() - t0
        self.metrics.inference.observe(took)

        msg: dict[str, Any] = {
            "type": "ai_guess", "round": rnd, "team": team, "seq": seq, "guesses": guesses,
        }
        envelope = {"origin": self.origin, "msg": msg}
        await self.r.publish(f"room:{room}", json.dumps(envelope, separators=(",", ":")))
        await self._done(entry_id, room, team)
        self.metrics.processed.inc()
        enq = _decimal(fields.get("enqueuedAt"))
        self.log.info(
            "ai_guess published", room=room, team=team, round=rnd, seq=seq, top=guesses[0]["label"],
            confidence=guesses[0]["confidence"], strokes=len(strokes),
            inferenceMs=round(took * 1000, 2),
            queueMs=None if enq is None else max(0, round(self.clock() * 1000) - enq),
        )
        return "guessed"

    async def _done(self, entry_id: str, room: str | None, team: str | None) -> None:
        await self.r.xack(self.cfg.stream, self.cfg.group, entry_id)
        if room and team:
            await self.r.delete(f"ai:pending:{room}:{team}")

    async def consume(self) -> None:
        """XREADGROUP loop until stopping. The entry in hand is always finished first."""
        group_ready = False
        backoff = 0.25
        while not self.stopping:
            try:
                if not group_ready:  # Redis may come up after the worker: retried like reads
                    await self.ensure_group()
                    group_ready = True
                resp = await self.r.xreadgroup(
                    self.cfg.group, self.cfg.pod, {self.cfg.stream: ">"},
                    count=1, block=self.cfg.block_ms,
                )
                backoff = 0.25
            except ResponseError as e:
                if "NOGROUP" in str(e):  # stream or group deleted (e.g. Redis restarted empty)
                    group_ready = False
                    continue
                raise
            except (RedisConnectionError, RedisTimeoutError, OSError) as e:
                self.redis_ok = False
                self.log.warn("redis unavailable", error=str(e), retryInS=backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 5.0)
                continue
            for _stream, entries in resp or []:
                for entry_id, fields in entries:
                    try:
                        await self.process(entry_id, fields)
                    except (RedisConnectionError, RedisTimeoutError, OSError) as e:
                        self.redis_ok = False
                        self.log.warn("redis lost mid-entry; left pending", id=entry_id,
                                      error=str(e))
                    except Exception as e:  # noqa: BLE001 (model or data error: keep consuming)
                        self.log.error("snapshot failed; left pending", id=entry_id,
                                       room=fields.get("room"), error=repr(e))

    async def heartbeat(self) -> None:
        """SET ai:last_ok <ms> EX 10 every second, also when idle (A's circuit breaker)."""
        while not self.stopping:
            try:
                now_ms = round(self.clock() * 1000)
                await self.r.set(LAST_OK, str(now_ms), ex=LAST_OK_TTL_S)
                if not self.redis_ok:
                    self.log.info("redis reachable")
                self.redis_ok = True
            except (RedisConnectionError, RedisTimeoutError, OSError) as e:
                if self.redis_ok:
                    self.log.warn("heartbeat failed", error=str(e))
                self.redis_ok = False
            await asyncio.sleep(self.cfg.heartbeat_s)

    async def queue_metric(self) -> None:
        """drawguess_ai_queue_pending = delivered-not-acked + not yet delivered (lag)."""
        while not self.stopping:
            try:
                for g in await self.r.xinfo_groups(self.cfg.stream):
                    if g.get("name") == self.cfg.group:
                        lag = g.get("lag")
                        self.metrics.queue_pending.set(int(g.get("pending", 0)) + int(lag or 0))
            except (ResponseError, RedisConnectionError, RedisTimeoutError, OSError):
                pass
            await asyncio.sleep(self.cfg.queue_metric_s)

    async def run(self, stop: asyncio.Event) -> int:
        """Until stop is set (SIGTERM). Returns the exit code: 1 if the consumer died."""
        tasks = [
            asyncio.create_task(self.heartbeat(), name="heartbeat"),
            asyncio.create_task(self.queue_metric(), name="queue_metric"),
        ]
        consumer = asyncio.create_task(self.consume(), name="consume")
        stopper = asyncio.create_task(stop.wait(), name="stop")
        await asyncio.wait({consumer, stopper}, return_when=asyncio.FIRST_COMPLETED)
        self.stopping = True  # readyz -> 503; consume() finishes the entry in hand, then exits
        self.log.info("stopping")
        code = 0
        try:
            await asyncio.wait_for(consumer, timeout=20)
        except TimeoutError:
            consumer.cancel()
        except Exception as e:  # noqa: BLE001 (unexpected: exit non-zero so the pod restarts)
            self.log.error("consumer crashed", error=repr(e))
            code = 1
        for t in (*tasks, stopper):
            t.cancel()
        await asyncio.gather(*tasks, stopper, return_exceptions=True)
        self._pool.shutdown(wait=True)
        return code

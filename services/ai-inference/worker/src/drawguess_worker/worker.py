"""The ai:snapshots consumer (docs/phase-0.5-design.md §3, steps 1-5) and the heartbeat.

Team mode (proto 2): the game-server sends a snapshot of each team's canvas about every second;
an entry carries the team and the seq of the canvas' last change. The worker reads that team's
canvas and keeps the strokes with seq <= the entry's (the canvas as it was then). An entry whose
canvas is empty by then (a clear came after it) is acknowledged without a guess. The
ai:pending:{room}:{team} key holds the entry's seq and is deleted only while it still does
(compare and delete), so a late worker never frees a newer snapshot's key.

Recovery (P2-5b, D10): every claim_interval_s the worker XAUTOCLAIMs entries that stayed
unacknowledged for claim_idle_ms (their worker died or hangs). Before running a claimed entry it
reads the delivery count (XPENDING): past max_deliveries the entry is a poison snapshot that
crashed every worker that tried it, so it goes to ai:dead with a reason, is XACKed and its
ai:pending flag deleted, without running it again.
"""

from __future__ import annotations

import asyncio
import json
import os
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
SNAPSHOT_FIELDS = ("room", "team", "round", "seq", "enqueuedAt")
# Delete KEYS[1] only while it holds ARGV[1] (the entry's seq), in one step.
RELEASE_PENDING = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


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
        crash: Callable[[int], Any] = os._exit,
    ):
        self.cfg = cfg
        self.r = redis
        self.classifier = classifier
        self.metrics = metrics
        self.log = log
        self.clock = clock
        self.crash = crash
        self.origin = f"ai-inference/{cfg.pod}"
        self.stopping = False
        self.redis_ok = False
        # One inference thread: the event loop stays free for the heartbeat and Redis (P0-5),
        # and ONNX Runtime uses intra_op_threads cores (D12).
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="onnx")
        self._claim_cursor = "0-0"
        self._release = redis.register_script(RELEASE_PENDING)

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

    async def process(self, entry_id: str, fields: dict[str, str], deliveries: int = 1) -> str:
        """Handle one entry. Returns guessed, stale, empty or bad. Raises on Redis or model errors:
        the entry then stays pending for recovery (P2-5b) and is not XACKed. deliveries > 1 means
        the entry was taken over from a worker that did not acknowledge it (logged with the
        guess, so the takeover delay can be read from queueMs)."""
        room, team = fields.get("room"), fields.get("team")
        rnd, seq = _decimal(fields.get("round")), _decimal(fields.get("seq"))
        if not _room_ok(room) or team not in TEAMS or rnd is None or rnd < 1 or not seq:
            self.log.warn("bad snapshot entry, dropped", id=entry_id, fields=fields)
            ok = _room_ok(room) and team in TEAMS and seq
            await self._done(entry_id, room if ok else None, team if ok else None, seq)
            return "bad"
        if self.cfg.fault_crash_room and room == self.cfg.fault_crash_room:
            # FAULT_CRASH_ROOM (P2-5b acceptance): die like a worker killed by this snapshot.
            self.log.error("fault injection: exiting on this snapshot", id=entry_id, room=room,
                           team=team, deliveries=deliveries)
            self.crash(1)
        current = await self.r.hget(f"room:{room}:state", "round")
        if current != str(rnd):
            self.log.debug("stale snapshot, dropped", room=room, team=team, round=rnd,
                           current=current)
            await self._done(entry_id, room, team, seq)
            return "stale"

        raw = await self.r.lrange(f"room:{room}:strokes:{team}", 0, -1)
        strokes = []
        for item in raw:
            try:
                s = json.loads(item)
            except ValueError:
                continue
            # The canvas as it was at the snapshot: strokes drawn since (larger seq) belong to
            # the next snapshot.
            if (isinstance(s, dict) and isinstance(s.get("points"), list)
                    and isinstance(s.get("seq"), int) and s["seq"] <= seq):
                strokes.append(s)
        if not strokes:
            # Cleared after the snapshot: three guesses for a blank canvas would mean nothing.
            self.log.debug("empty canvas, dropped", room=room, team=team, round=rnd, seq=seq)
            await self._done(entry_id, room, team, seq)
            return "empty"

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
        await self._done(entry_id, room, team, seq)
        self.metrics.processed.inc()
        enq = _decimal(fields.get("enqueuedAt"))
        self.log.info(
            "ai_guess published", room=room, team=team, round=rnd, seq=seq, top=guesses[0]["label"],
            confidence=guesses[0]["confidence"], strokes=len(strokes), deliveries=deliveries,
            inferenceMs=round(took * 1000, 2),
            queueMs=None if enq is None else max(0, round(self.clock() * 1000) - enq),
        )
        return "guessed"

    async def handle(self, entry_id: str, fields: dict[str, str], deliveries: int = 1) -> str:
        """process() with its failures contained: a Redis or model error leaves the entry
        pending (not XACKed), for recovery by reclaim(). Returns the outcome."""
        try:
            return await self.process(entry_id, fields, deliveries)
        except (RedisConnectionError, RedisTimeoutError, OSError) as e:
            self.redis_ok = False
            self.log.warn("redis lost mid-entry; left pending", id=entry_id, error=str(e))
        except Exception as e:  # noqa: BLE001 (model or data error: keep consuming)
            self.log.error("snapshot failed; left pending", id=entry_id,
                           room=fields.get("room"), team=fields.get("team"), error=repr(e))
        return "failed"

    async def reclaim(self) -> list[tuple[str, str]]:
        """One XAUTOCLAIM pass (count 10). Returns (entry id, outcome) per claimed entry.
        Redis errors propagate to consume(), which backs off."""
        resp = await self.r.xautoclaim(
            self.cfg.stream, self.cfg.group, self.cfg.pod,
            min_idle_time=self.cfg.claim_idle_ms, start_id=self._claim_cursor, count=10,
        )
        self._claim_cursor = resp[0] or "0-0"  # "0-0": the whole pending list was scanned
        done = []
        for entry_id, fields in resp[1]:
            if not fields:  # deleted from the stream while pending (Redis < 7 returns it)
                await self.r.xack(self.cfg.stream, self.cfg.group, entry_id)
                continue
            pend = await self.r.xpending_range(
                self.cfg.stream, self.cfg.group, min=entry_id, max=entry_id, count=1)
            deliveries = int(pend[0]["times_delivered"]) if pend else 1
            self.log.warn("claimed an abandoned snapshot", id=entry_id, room=fields.get("room"),
                          team=fields.get("team"), deliveries=deliveries)
            if deliveries > self.cfg.max_deliveries:
                await self.dead_letter(entry_id, fields, deliveries)
                done.append((entry_id, "dead"))
            else:
                done.append((entry_id, await self.handle(entry_id, fields, deliveries)))
        return done

    async def dead_letter(self, entry_id: str, fields: dict[str, str], deliveries: int) -> None:
        """XADD ai:dead (the entry's fields + reason), XACK, release its ai:pending key."""
        room, team = fields.get("room"), fields.get("team")
        seq = _decimal(fields.get("seq"))
        ok = _room_ok(room) and team in TEAMS and seq
        reason = f"delivered {deliveries} times without XACK"
        if all(fields.get(k) for k in SNAPSHOT_FIELDS):
            dead = {k: fields[k] for k in SNAPSHOT_FIELDS}
            await self.r.xadd(self.cfg.dead_stream, {**dead, "reason": reason},
                              maxlen=10_000, approximate=True)
        await self._done(entry_id, room if ok else None, team if ok else None, seq)
        self.log.error("snapshot dead-lettered", id=entry_id, room=room, team=team,
                       round=fields.get("round"), seq=fields.get("seq"), reason=reason)

    async def _done(self, entry_id: str, room: str | None, team: str | None,
                    seq: int | None) -> None:
        """XACK, then delete ai:pending:{room}:{team} only while it holds this entry's seq.
        Without a valid seq the key is left to expire (EX 5)."""
        await self.r.xack(self.cfg.stream, self.cfg.group, entry_id)
        if room and team and seq:
            await self._release(keys=[f"ai:pending:{room}:{team}"], args=[str(seq)])

    async def consume(self) -> None:
        """XREADGROUP loop until stopping, with an XAUTOCLAIM pass every claim_interval_s.
        The entry in hand is always finished first."""
        group_ready = False
        backoff = 0.25
        loop = asyncio.get_running_loop()
        next_claim = 0.0
        # Wake up at least as often as reclaim() is due, also when the stream is quiet.
        block_ms = min(self.cfg.block_ms, max(1, int(self.cfg.claim_interval_s * 1000)))
        while not self.stopping:
            try:
                if not group_ready:  # Redis may come up after the worker: retried like reads
                    await self.ensure_group()
                    group_ready = True
                if loop.time() >= next_claim:
                    next_claim = loop.time() + self.cfg.claim_interval_s
                    await self.reclaim()
                    if self.stopping:
                        break
                resp = await self.r.xreadgroup(
                    self.cfg.group, self.cfg.pod, {self.cfg.stream: ">"},
                    count=1, block=block_ms,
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
                    await self.handle(entry_id, fields)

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

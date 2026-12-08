"""P1-3 acceptance on a real Redis (make dev-deps): skipped when none is reachable.

R3: uses database TEST_REDIS_DB (default 13) of REDIS_URL (default 127.0.0.1:16379), refuses
to run if that database is not empty, and deletes only the keys it created.
"""

from __future__ import annotations

import asyncio
import json
import os
import time

import pytest
from redis.asyncio import Redis

from drawguess_worker.config import Config
from drawguess_worker.worker import Worker

ROOM = "p13-acceptance"


def _url() -> str:
    base = os.environ.get("REDIS_URL", "redis://127.0.0.1:16379").rstrip("/")
    base = base.rsplit("/", 1)[0] if base.count("/") > 2 else base
    return f"{base}/{os.environ.get('TEST_REDIS_DB', '13')}"


def test_cat_in_top3_within_one_second(real_classifier, metrics, logger, cat, contract):
    async def go():
        r = Redis.from_url(_url(), decode_responses=True, socket_connect_timeout=1)
        try:
            await r.ping()
        except Exception:  # noqa: BLE001
            await r.aclose()
            pytest.skip(f"no Redis at {_url()} (make dev-deps)")
        if await r.dbsize() != 0:
            await r.aclose()
            pytest.fail(f"refusing to run: {_url()} is not empty (R3)")
        cfg = Config(redis_url=_url(), pod="p13-test")
        w = Worker(cfg, r, real_classifier, metrics, logger)
        stop = asyncio.Event()
        task = asyncio.create_task(w.run(stop))
        sub = r.pubsub()
        try:
            await sub.subscribe(f"room:{ROOM}")
            await sub.get_message(timeout=1)
            await asyncio.sleep(0.2)  # the worker creates the group
            await r.hset(f"room:{ROOM}:state", "round", "1")
            await r.rpush(f"room:{ROOM}:strokes:a",
                          *[json.dumps({**s, "team": "a"}) for s in cat["strokes"]])
            t0 = time.perf_counter()
            await r.set(f"ai:pending:{ROOM}:a", str(len(cat["strokes"])), nx=True, ex=5)
            await r.xadd("ai:snapshots", {"room": ROOM, "team": "a", "round": "1",
                                          "seq": str(len(cat["strokes"])),
                                          "enqueuedAt": str(int(time.time() * 1000))})
            msg = None
            while msg is None and time.perf_counter() - t0 < 1.0:
                msg = await sub.get_message(ignore_subscribe_messages=True, timeout=0.05)
            took = time.perf_counter() - t0
            assert msg is not None, "no ai_guess within 1 s"
            envelope = json.loads(msg["data"])
            contract("ai-stream.schema.json#/$defs/aiGuessEnvelope", envelope)
            labels = [g["label"] for g in envelope["msg"]["guesses"]]
            print(f"\nai_guess after {took * 1000:.1f} ms: {envelope['msg']['guesses']}")
            assert "cat" in labels
            assert took < 1.0
            assert envelope["msg"]["team"] == "a"
            # The worker publishes first, then XACKs and DELs the flag (I2 §3 steps 4-5): the
            # guess can arrive before those two, so give them a moment.
            deadline = time.perf_counter() + 1.0
            while time.perf_counter() < deadline and (
                await r.exists(f"ai:pending:{ROOM}:a")
                or (await r.xpending("ai:snapshots", "ai-workers"))["pending"]
            ):
                await asyncio.sleep(0.01)
            assert await r.exists(f"ai:pending:{ROOM}:a") == 0
            assert (await r.xpending("ai:snapshots", "ai-workers"))["pending"] == 0
        finally:
            stop.set()
            await asyncio.wait_for(task, 5)
            await sub.aclose()
            await r.delete(f"room:{ROOM}:state", f"room:{ROOM}:strokes:a",
                           f"ai:pending:{ROOM}:a", "ai:snapshots", "ai:last_ok")
            await r.aclose()

    asyncio.run(go())


def test_entry_of_a_dead_worker_is_answered_after_claim_idle(real_classifier, metrics, logger,
                                                             cat):
    """P2-5b on a real Redis with the production timing: a pod reads a snapshot and dies;
    the surviving worker takes it over after claim_idle_ms (3 s) and publishes the guess."""

    async def go():
        r = Redis.from_url(_url(), decode_responses=True, socket_connect_timeout=1)
        try:
            await r.ping()
        except Exception:  # noqa: BLE001
            await r.aclose()
            pytest.skip(f"no Redis at {_url()} (make dev-deps)")
        if await r.dbsize() != 0:
            await r.aclose()
            pytest.fail(f"refusing to run: {_url()} is not empty (R3)")
        cfg = Config(redis_url=_url(), pod="p25b-survivor")
        w = Worker(cfg, r, real_classifier, metrics, logger)
        stop = asyncio.Event()
        task = asyncio.create_task(w.run(stop))
        sub = r.pubsub()
        try:
            await sub.subscribe(f"room:{ROOM}")
            await sub.get_message(timeout=1)
            await asyncio.sleep(0.2)  # the worker creates the group
            await r.hset(f"room:{ROOM}:state", "round", "1")
            await r.rpush(f"room:{ROOM}:strokes:a",
                          *[json.dumps({**s, "team": "a"}) for s in cat["strokes"]])
            # The snapshot is delivered to a pod that dies before XACK. The survivor is
            # blocked in XREADGROUP meanwhile, so add the entry and read it for the dead pod
            # in one round trip.
            pipe = r.pipeline(transaction=True)
            pipe.set(f"ai:pending:{ROOM}:a", str(len(cat["strokes"])), nx=True, ex=5)
            pipe.xadd("ai:snapshots", {"room": ROOM, "team": "a", "round": "1",
                                       "seq": str(len(cat["strokes"])),
                                       "enqueuedAt": str(int(time.time() * 1000))})
            pipe.xreadgroup("ai-workers", "p25b-dead", {"ai:snapshots": ">"}, count=1)
            t0 = time.perf_counter()
            *_, read = await pipe.execute()
            assert read, "the dead pod did not get the entry"
            msg = None
            limit = cfg.claim_idle_ms / 1000 + cfg.claim_interval_s + 1.0
            while msg is None and time.perf_counter() - t0 < limit:
                msg = await sub.get_message(ignore_subscribe_messages=True, timeout=0.05)
            took = time.perf_counter() - t0
            assert msg is not None, f"no ai_guess within {limit:.2f} s"
            envelope = json.loads(msg["data"])
            print(f"\nai_guess {took:.2f} s after the dead pod read the snapshot "
                  f"(claim_idle_ms={cfg.claim_idle_ms}): {envelope['msg']['guesses'][0]}")
            assert envelope["origin"] == "ai-inference/p25b-survivor"
            assert took >= cfg.claim_idle_ms / 1000  # not stolen from a live worker
            deadline = time.perf_counter() + 1.0
            while time.perf_counter() < deadline and (
                (await r.xpending("ai:snapshots", "ai-workers"))["pending"]
            ):
                await asyncio.sleep(0.01)
            assert (await r.xpending("ai:snapshots", "ai-workers"))["pending"] == 0
        finally:
            stop.set()
            await asyncio.wait_for(task, 5)
            await sub.aclose()
            await r.delete(f"room:{ROOM}:state", f"room:{ROOM}:strokes:a",
                           f"ai:pending:{ROOM}:a", "ai:snapshots", "ai:last_ok", "ai:dead")
            await r.aclose()

    asyncio.run(go())

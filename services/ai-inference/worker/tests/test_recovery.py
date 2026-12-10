"""P2-5b recovery against an in-memory Redis (fakeredis): abandoned entries are taken over, a
poison snapshot ends in ai:dead after two attempts, and other rooms keep getting guesses.

A worker that "dies" is simulated by a consumer that reads an entry and never acknowledges it.
claim_idle_ms is shortened to 50 ms so the tests do not wait 3 s.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import time

import fakeredis
import pytest

from drawguess_worker.worker import Worker

GOOD = [{"label": "cat", "confidence": 0.9}, {"label": "dog", "confidence": 0.05},
        {"label": "pig", "confidence": 0.01}]
IDLE_S = 0.06  # a little more than claim_idle_ms


class Poisonable:
    """Answers GOOD, but raises on a canvas holding a stroke marked poison (stands in for a
    snapshot that crashes the worker: in a pod, an OOM kill or a native crash)."""

    def __init__(self):
        self.calls = 0

    def guess(self, strokes):
        self.calls += 1
        if any(s.get("poison") for s in strokes):
            raise RuntimeError("poison snapshot")
        return GOOD


@pytest.fixture
def rcfg(cfg):
    return dataclasses.replace(cfg, claim_idle_ms=50, claim_interval_s=0.02)


async def snapshot(r, room, team="a", poison=False):
    """A canvas with one stroke (seq 1) and its snapshot (seq 1, the canvas' last change), as
    the game-server writes them."""
    await r.hset(f"room:{room}:state", "round", "1")
    stroke = {"seq": 1, "team": team, "points": [[0.1, 0.1], [0.9, 0.9]], "width": 4}
    if poison:
        stroke["poison"] = True
    await r.rpush(f"room:{room}:strokes:{team}", json.dumps(stroke))
    await r.set(f"ai:pending:{room}:{team}", "1", nx=True, ex=5)
    return await r.xadd("ai:snapshots", {"room": room, "team": team, "round": "1", "seq": "1",
                                         "enqueuedAt": str(int(time.time() * 1000))})


async def setup(cfg, classifier, metrics, logger):
    r = fakeredis.FakeAsyncRedis(decode_responses=True)
    w = Worker(cfg, r, classifier, metrics, logger)
    await w.ensure_group()
    return r, w


async def crashed_worker_reads(r, cfg):
    """Another pod reads one entry and dies before XACK."""
    resp = await r.xreadgroup(cfg.group, "drawguess-ai-inference-dead", {cfg.stream: ">"},
                              count=1)
    (_stream, [(entry_id, _fields)]), = resp
    return entry_id


async def pending(r, cfg):
    return (await r.xpending(cfg.stream, cfg.group))["pending"]


def test_an_abandoned_entry_is_taken_over(rcfg, metrics, logger, log_buf):
    async def go():
        clf = Poisonable()
        r, w = await setup(rcfg, clf, metrics, logger)
        sub = r.pubsub()
        await sub.subscribe("room:room-1")
        await sub.get_message(timeout=1)
        await snapshot(r, "room-1")
        entry_id = await crashed_worker_reads(r, rcfg)

        assert await w.reclaim() == []  # not idle long enough: its worker may still be busy
        await asyncio.sleep(IDLE_S)
        assert await w.reclaim() == [(entry_id, "guessed")]

        msg = await sub.get_message(ignore_subscribe_messages=True, timeout=1)
        envelope = json.loads(msg["data"])
        assert envelope["origin"] == f"ai-inference/{rcfg.pod}"
        assert envelope["msg"]["team"] == "a" and envelope["msg"]["seq"] == 1
        assert await pending(r, rcfg) == 0
        assert await r.exists("ai:pending:room-1:a") == 0
        assert await r.xlen(rcfg.dead_stream) == 0
        assert '"claimed an abandoned snapshot"' in log_buf.getvalue()
        # the guess line says it was a takeover and how long the snapshot waited in all
        [pub] = [json.loads(x) for x in log_buf.getvalue().splitlines()
                 if '"ai_guess published"' in x]
        assert pub["deliveries"] == 2 and pub["queueMs"] >= rcfg.claim_idle_ms

    asyncio.run(go())


def test_poison_snapshot_dead_lettered_after_two_attempts(rcfg, metrics, logger, log_buf,
                                                          contract):
    async def go():
        clf = Poisonable()
        r, w = await setup(rcfg, clf, metrics, logger)
        poison_id = await snapshot(r, "poison-1", team="b", poison=True)
        await snapshot(r, "room-1")

        # attempt 1: a worker reads the poison snapshot and crashes on it
        assert await crashed_worker_reads(r, rcfg) == poison_id
        # meanwhile the other room is served as usual
        resp = await r.xreadgroup(rcfg.group, rcfg.pod, {rcfg.stream: ">"}, count=1)
        (_s, [(good_id, good_fields)]), = resp
        assert await w.handle(good_id, good_fields) == "guessed"

        # attempt 2: this worker takes it over and fails on it too (left pending)
        await asyncio.sleep(IDLE_S)
        assert await w.reclaim() == [(poison_id, "failed")]
        assert clf.calls == 2
        assert await pending(r, rcfg) == 1

        # third delivery: dead-lettered without running it again
        await asyncio.sleep(IDLE_S)
        assert await w.reclaim() == [(poison_id, "dead")]
        assert clf.calls == 2
        assert await pending(r, rcfg) == 0
        assert await r.exists("ai:pending:poison-1:b") == 0  # the canvas can be sent again

        [(_id, dead)] = await r.xrange(rcfg.dead_stream)
        contract("ai-stream.schema.json#/$defs/deadEntry", dead)
        assert dead["room"] == "poison-1" and dead["team"] == "b" and dead["seq"] == "1"
        assert dead["reason"] == "delivered 3 times without XACK"
        assert '"snapshot dead-lettered"' in log_buf.getvalue()

        # and the next snapshot of another room is still answered
        await r.delete("ai:pending:room-1:a")
        await r.delete("room:room-1:strokes:a")
        await snapshot(r, "room-1")
        resp = await r.xreadgroup(rcfg.group, rcfg.pod, {rcfg.stream: ">"}, count=1)
        (_s, [(nid, nfields)]), = resp
        assert await w.handle(nid, nfields) == "guessed"

    asyncio.run(go())


def test_the_consume_loop_reclaims_by_itself(rcfg, metrics, logger):
    """Run the worker as in a pod: an entry left by a dead worker gets its ai_guess."""

    async def go():
        clf = Poisonable()
        r, w = await setup(rcfg, clf, metrics, logger)
        sub = r.pubsub()
        await sub.subscribe("room:room-1")
        await sub.get_message(timeout=1)
        await snapshot(r, "room-1")
        await crashed_worker_reads(r, rcfg)
        stop = asyncio.Event()
        task = asyncio.create_task(w.run(stop))
        try:
            msg = None
            t0 = time.perf_counter()
            while msg is None and time.perf_counter() - t0 < 2:
                msg = await sub.get_message(ignore_subscribe_messages=True, timeout=0.05)
            assert msg is not None, "the abandoned entry was not taken over"
            assert json.loads(msg["data"])["msg"]["guesses"] == GOOD
        finally:
            stop.set()
            assert await asyncio.wait_for(task, 5) == 0
        assert await pending(r, rcfg) == 0

    asyncio.run(go())


def test_a_failed_entry_is_retried_by_the_same_worker(rcfg, metrics, logger):
    """With one replica, the worker takes back its own failed entry (e.g. a transient model
    error), so a single pod also recovers."""

    async def go():
        calls = []

        class FlakyOnce:
            def guess(self, strokes):
                calls.append(1)
                if len(calls) == 1:
                    raise RuntimeError("transient")
                return GOOD

        r, w = await setup(rcfg, FlakyOnce(), metrics, logger)
        await snapshot(r, "room-1")
        resp = await r.xreadgroup(rcfg.group, rcfg.pod, {rcfg.stream: ">"}, count=1)
        (_s, [(eid, fields)]), = resp
        assert await w.handle(eid, fields) == "failed"
        await asyncio.sleep(IDLE_S)
        assert await w.reclaim() == [(eid, "guessed")]
        assert await pending(r, rcfg) == 0

    asyncio.run(go())


class Crashed(BaseException):
    """Stands in for os._exit: nothing after it runs, and handle() does not catch it."""


def test_fault_crash_room_exits_before_xack_and_ends_in_ai_dead(rcfg, metrics, logger, log_buf):
    """FAULT_CRASH_ROOM, the switch used to check P2-5b on the cluster: every worker exits on
    that room's snapshot without XACK, the third delivery is dead-lettered, other rooms are
    answered. Off (empty) by default."""
    async def go():
        cfg = dataclasses.replace(rcfg, fault_crash_room="poison-1")
        codes = []

        def crash(code):
            codes.append(code)
            raise Crashed

        r = fakeredis.FakeAsyncRedis(decode_responses=True)
        w = Worker(cfg, r, Poisonable(), metrics, logger, crash=crash)
        await w.ensure_group()
        poison_id = await snapshot(r, "poison-1")
        await snapshot(r, "room-1")
        resp = await r.xreadgroup(cfg.group, cfg.pod, {cfg.stream: ">"}, count=2)
        (_s, [(pid, pfields), (gid, gfields)]), = resp
        assert pid == poison_id

        with pytest.raises(Crashed):  # delivery 1
            await w.handle(pid, pfields)
        assert codes == [1]
        assert await w.handle(gid, gfields) == "guessed"  # another room: answered
        assert await pending(r, cfg) == 1  # only the poison entry, not acknowledged

        await asyncio.sleep(IDLE_S)
        with pytest.raises(Crashed):  # delivery 2: the next worker dies on it too
            await w.reclaim()
        await asyncio.sleep(IDLE_S)
        assert await w.reclaim() == [(poison_id, "dead")]  # delivery 3: not run again
        assert codes == [1, 1] and await pending(r, cfg) == 0
        assert await r.xlen(cfg.dead_stream) == 1
        assert log_buf.getvalue().count('"fault injection: exiting on this snapshot"') == 2

    asyncio.run(go())


def test_fault_crash_room_is_off_by_default(rcfg, metrics, logger):
    async def go():
        r = fakeredis.FakeAsyncRedis(decode_responses=True)
        w = Worker(rcfg, r, Poisonable(), metrics, logger, crash=lambda code: pytest.fail("exit"))
        await w.ensure_group()
        await snapshot(r, "poison-1")
        resp = await r.xreadgroup(rcfg.group, rcfg.pod, {rcfg.stream: ">"}, count=1)
        (_s, [(eid, fields)]), = resp
        assert await w.handle(eid, fields) == "guessed"

    asyncio.run(go())

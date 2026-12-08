"""Worker against an in-memory Redis (fakeredis): the I2 steps, end to end."""

from __future__ import annotations

import asyncio
import json
import time

import fakeredis
import pytest

from drawguess_worker.worker import Worker

ROOM = "demo-1"


def run(coro):
    return asyncio.run(coro)


async def seed(r, strokes, round_="1", state_round="1", team="a"):
    """The team's canvas holds `strokes` (seq 1..n); the snapshot's seq is n, the canvas' last
    change, and ai:pending holds it (as the game-server writes them)."""
    await r.hset(f"room:{ROOM}:state", "round", state_round)
    for s in strokes:
        await r.rpush(f"room:{ROOM}:strokes:{team}", json.dumps({**s, "team": team}))
    seq = str(strokes[-1]["seq"] if strokes else 1)
    await r.set(f"ai:pending:{ROOM}:{team}", seq, nx=True, ex=5)
    return await r.xadd("ai:snapshots", {
        "room": ROOM, "team": team, "round": round_, "seq": seq,
        "enqueuedAt": str(int(time.time() * 1000)),
    })


async def setup(cfg, classifier, metrics, logger):
    r = fakeredis.FakeAsyncRedis(decode_responses=True)
    w = Worker(cfg, r, classifier, metrics, logger)
    await w.ensure_group()
    return r, w


async def read_one(w):
    resp = await w.r.xreadgroup(w.cfg.group, w.cfg.pod, {w.cfg.stream: ">"}, count=1)
    (_stream, [(entry_id, fields)]), = resp
    return entry_id, fields


async def pending_count(r):
    return (await r.xpending("ai:snapshots", "ai-workers"))["pending"]


def test_snapshot_becomes_a_valid_ai_guess(cfg, dummy_classifier, metrics, logger, cat,
                                           contract):
    async def go():
        r, w = await setup(cfg, dummy_classifier, metrics, logger)
        sub = r.pubsub()
        await sub.subscribe(f"room:{ROOM}")
        await sub.get_message(timeout=1)  # subscribe confirmation
        await seed(r, cat["strokes"])
        entry_id, fields = await read_one(w)
        contract("ai-stream.schema.json#/$defs/snapshotEntry", fields)
        assert await w.process(entry_id, fields) == "guessed"
        msg = await sub.get_message(ignore_subscribe_messages=True, timeout=1)
        envelope = json.loads(msg["data"])
        contract("ai-stream.schema.json#/$defs/aiGuessEnvelope", envelope)
        contract("ai-stream.schema.json#/$defs/pubsubEnvelope", envelope)
        assert envelope["origin"] == f"ai-inference/{cfg.pod}"
        assert envelope["msg"]["round"] == 1 and envelope["msg"]["seq"] == len(cat["strokes"])
        assert envelope["msg"]["team"] == "a"
        assert await pending_count(r) == 0  # XACKed
        assert await r.exists(f"ai:pending:{ROOM}:a") == 0
        assert metrics.processed._value.get() == 1
        assert metrics.inference._sum.get() > 0

    run(go())


def test_stale_round_is_acked_without_a_guess(cfg, dummy_classifier, metrics, logger, cat):
    async def go():
        r, w = await setup(cfg, dummy_classifier, metrics, logger)
        sub = r.pubsub()
        await sub.subscribe(f"room:{ROOM}")
        await sub.get_message(timeout=1)
        await seed(r, cat["strokes"], round_="1", state_round="2")
        assert await w.process(*await read_one(w)) == "stale"
        assert await sub.get_message(ignore_subscribe_messages=True, timeout=0.2) is None
        assert await pending_count(r) == 0
        assert await r.exists(f"ai:pending:{ROOM}:a") == 0
        assert metrics.processed._value.get() == 0

    run(go())


def test_bad_entry_is_dropped(cfg, dummy_classifier, metrics, logger, log_buf):
    async def go():
        r, w = await setup(cfg, dummy_classifier, metrics, logger)
        await r.xadd("ai:snapshots", {"room": "Bad Room!", "round": "x"})
        assert await w.process(*await read_one(w)) == "bad"
        await r.xadd("ai:snapshots", {"room": ROOM, "team": "c", "round": "1", "seq": "3"})
        assert await w.process(*await read_one(w)) == "bad"
        assert await pending_count(r) == 0
        assert "bad snapshot entry" in log_buf.getvalue()

    run(go())


def test_model_error_leaves_the_entry_pending(cfg, metrics, logger, cat):
    class Broken:
        def guess(self, strokes):
            raise RuntimeError("boom")

    async def go():
        r, w = await setup(cfg, Broken(), metrics, logger)
        await seed(r, cat["strokes"])
        with pytest.raises(RuntimeError):
            await w.process(*await read_one(w))
        assert await pending_count(r) == 1  # for XAUTOCLAIM / dead-letter (P2-5b)
        assert await r.exists(f"ai:pending:{ROOM}:a") == 1

    run(go())


def test_group_creation_is_idempotent(cfg, dummy_classifier, metrics, logger):
    async def go():
        r, w = await setup(cfg, dummy_classifier, metrics, logger)
        await w.ensure_group()  # BUSYGROUP ignored
        groups = await r.xinfo_groups("ai:snapshots")
        assert [g["name"] for g in groups] == ["ai-workers"]

    run(go())


def test_run_publishes_within_one_second_heartbeats_and_stops(cfg, dummy_classifier, metrics,
                                                              logger, cat, log_buf, contract):
    async def go():
        r = fakeredis.FakeAsyncRedis(decode_responses=True)
        w = Worker(cfg, r, dummy_classifier, metrics, logger)
        stop = asyncio.Event()
        task = asyncio.create_task(w.run(stop))
        sub = r.pubsub()
        await sub.subscribe(f"room:{ROOM}")
        await sub.get_message(timeout=1)
        for _ in range(100):  # the worker creates the group on start
            if await r.exists("ai:snapshots"):
                break
            await asyncio.sleep(0.01)
        t0 = time.perf_counter()
        await seed(r, cat["strokes"])
        msg = None
        while msg is None and time.perf_counter() - t0 < 1.0:
            msg = await sub.get_message(ignore_subscribe_messages=True, timeout=0.05)
        took = time.perf_counter() - t0
        assert msg is not None, "no ai_guess within 1 s"
        assert took < 1.0
        contract("ai-stream.schema.json#/$defs/aiGuessEnvelope", json.loads(msg["data"]))

        last_ok = await r.get("ai:last_ok")
        contract("ai-stream.schema.json#/$defs/lastOkValue", last_ok)
        assert 0 < await r.ttl("ai:last_ok") <= 10
        assert w.ready
        await asyncio.sleep(0.15)
        assert metrics.queue_pending._value.get() == 0

        stop.set()
        await asyncio.wait_for(task, 3)
        assert not w.ready  # readyz 503 once stopping
        for line in log_buf.getvalue().splitlines():
            contract("services.schema.json#/$defs/logLine", json.loads(line))

    run(go())


def test_redis_down_at_start_then_back(cfg, dummy_classifier, metrics, logger, cat):
    """In Kubernetes Redis may start after the worker: keep retrying, then work normally."""
    async def go():
        server = fakeredis.FakeServer()
        server.connected = False
        r = fakeredis.FakeAsyncRedis(server=server, decode_responses=True)
        w = Worker(cfg, r, dummy_classifier, metrics, logger)
        stop = asyncio.Event()
        task = asyncio.create_task(w.run(stop))
        await asyncio.sleep(0.3)
        assert not task.done() and not w.ready
        server.connected = True
        for _ in range(200):
            if w.ready and await r.exists("ai:snapshots"):
                break
            await asyncio.sleep(0.02)
        assert w.ready
        await seed(r, cat["strokes"])
        for _ in range(100):
            if metrics.processed._value.get() == 1:
                break
            await asyncio.sleep(0.02)
        assert metrics.processed._value.get() == 1
        stop.set()
        assert await asyncio.wait_for(task, 5) == 0

    run(go())


def test_only_the_team_canvas_up_to_the_snapshot_is_seen(cfg, metrics, logger, cat):
    """The snapshot is the team's canvas up to its seq, that stroke included: strokes drawn
    since (larger seq, while the AI works) and the other team's canvas are not part of it."""
    seen = []

    class Spy:
        def guess(self, strokes):
            seen.append([s["seq"] for s in strokes])
            return [{"label": "cat", "confidence": 0.9}, {"label": "dog", "confidence": 0.05},
                    {"label": "pig", "confidence": 0.01}]

    async def go():
        r, w = await setup(cfg, Spy(), metrics, logger)
        strokes = cat["strokes"][:3]  # seq 1, 2, 3; the snapshot is seq 3
        await seed(r, strokes, team="b")
        late = {**cat["strokes"][3], "seq": 5, "team": "b"}  # drawn after the snapshot
        await r.rpush(f"room:{ROOM}:strokes:b", json.dumps(late))
        await r.rpush(f"room:{ROOM}:strokes:a", json.dumps({**cat["strokes"][4], "team": "a"}))
        assert await w.process(*await read_one(w)) == "guessed"
        assert seen == [[1, 2, 3]]
        assert await r.exists(f"ai:pending:{ROOM}:b") == 0

    run(go())


def test_canvas_cleared_after_the_snapshot_gets_no_guess(cfg, dummy_classifier, metrics, logger,
                                                         cat):
    """A clear after the snapshot leaves only later strokes (or none): nothing to guess, so the
    entry is acknowledged and the pending key released without publishing."""

    async def go():
        r, w = await setup(cfg, dummy_classifier, metrics, logger)
        sub = r.pubsub()
        await sub.subscribe(f"room:{ROOM}")
        await sub.get_message(timeout=1)
        await seed(r, cat["strokes"][:3])  # snapshot seq 3
        # clear (seq 4) empties the list; a stroke drawn after it has seq 5
        await r.delete(f"room:{ROOM}:strokes:a")
        await r.rpush(f"room:{ROOM}:strokes:a", json.dumps({**cat["strokes"][4], "team": "a"}))
        assert await w.process(*await read_one(w)) == "empty"
        assert await sub.get_message(ignore_subscribe_messages=True, timeout=0.2) is None
        assert await pending_count(r) == 0
        assert await r.exists(f"ai:pending:{ROOM}:a") == 0
        assert metrics.processed._value.get() == 0

    run(go())


@pytest.mark.parametrize("outcome", ["guessed", "stale", "empty", "dead"])
def test_a_newer_snapshot_keeps_its_pending_key(cfg, dummy_classifier, metrics, logger, cat,
                                                outcome):
    """Compare and delete: when the pending key already holds a newer snapshot's seq (this one's
    key expired and the game-server sent the next), finishing this entry must not free it."""

    async def go():
        r, w = await setup(cfg, dummy_classifier, metrics, logger)
        await seed(r, cat["strokes"][:3], state_round="2" if outcome == "stale" else "1")
        if outcome == "empty":
            await r.delete(f"room:{ROOM}:strokes:a")
        await r.set(f"ai:pending:{ROOM}:a", "9", ex=5)  # the next snapshot, seq 9
        entry_id, fields = await read_one(w)
        if outcome == "dead":
            await w.dead_letter(entry_id, fields, 3)
        else:
            assert await w.process(entry_id, fields) == outcome
        assert await pending_count(r) == 0
        assert await r.get(f"ai:pending:{ROOM}:a") == "9"

    run(go())

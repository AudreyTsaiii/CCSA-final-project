from __future__ import annotations

import json
import urllib.error
import urllib.request

from drawguess_worker.config import Config
from drawguess_worker.probes import serve

from .conftest import CONTRACTS


def get(port: int, path: str) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=2) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def test_healthz_readyz_metrics(metrics):
    state = {"ready": False}
    server = serve(0, lambda: state["ready"], metrics.registry, host="127.0.0.1")
    port = server.server_address[1]
    try:
        assert get(port, "/healthz")[0] == 200
        assert get(port, "/readyz")[0] == 503
        state["ready"] = True
        assert get(port, "/readyz")[0] == 200
        code, body = get(port, "/metrics")
        assert code == 200
        names = [m["name"] for m in json.loads((CONTRACTS / "metrics.json").read_text())["metrics"]
                 if m["service"] == "ai-inference"]
        for name in names:
            assert f"# TYPE {name} " in body, name
        assert 'le="0.15"' in body  # contract buckets
        assert "room=" not in body
        assert get(port, "/nope")[0] == 404
    finally:
        server.shutdown()


def test_config_from_env():
    c = Config.from_env({
        "REDIS_URL": "redis://drawguess-redis:6379", "MODEL_PATH": "/m.onnx", "PORT": "9000",
        "POD_NAME": "p-1", "VERSION": "abc1234", "LOG_LEVEL": "DEBUG",
        "ORT_INTRA_OP_THREADS": "2", "FAULT_CRASH_ROOM": "poison-1",
    })
    assert c.fault_crash_room == "poison-1"
    assert (c.redis_url, c.model_path, c.port, c.pod, c.version, c.log_level,
            c.intra_op_threads) == ("redis://drawguess-redis:6379", "/m.onnx", 9000, "p-1",
                                    "abc1234", "debug", 2)
    d = Config.from_env({})
    assert d.redis_url == "redis://127.0.0.1:16379"  # R3
    assert d.model_path == "/app/model/model.onnx" and d.port == 8080 and d.intra_op_threads == 1
    assert d.fault_crash_room == ""  # off unless set

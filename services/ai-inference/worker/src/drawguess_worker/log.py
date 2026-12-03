"""One JSON object per line on stdout (contracts/services.schema.json#/$defs/logLine)."""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime
from typing import Any

LEVELS = {"debug": 10, "info": 20, "warn": 30, "error": 40}


class Logger:
    def __init__(self, pod: str, component: str, version: str, level: str = "info", out=None):
        self._base = {"pod": pod, "component": component, "version": version}
        self._min = LEVELS.get(level, 20)
        self._out = out or sys.stdout

    def log(self, level: str, msg: str, **fields: Any) -> None:
        if LEVELS[level] < self._min:
            return
        ts = datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        line = {"ts": ts, "level": level, "msg": msg, **self._base, **fields}
        self._out.write(json.dumps(line, separators=(",", ":")) + "\n")
        self._out.flush()

    def debug(self, msg: str, **f: Any) -> None:
        self.log("debug", msg, **f)

    def info(self, msg: str, **f: Any) -> None:
        self.log("info", msg, **f)

    def warn(self, msg: str, **f: Any) -> None:
        self.log("warn", msg, **f)

    def error(self, msg: str, **f: Any) -> None:
        self.log("error", msg, **f)

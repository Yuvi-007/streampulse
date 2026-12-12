"""WebSocket fan-out hub, e2e latency tracker and metrics normalisation."""

import asyncio
import logging
import math
import time
from collections import deque
from dataclasses import dataclass, field

import orjson
from fastapi import WebSocket

from config import utc_iso_ms

log = logging.getLogger("backend.bus")
SEND_TIMEOUT_S = 2.0
E2E_WINDOW_S = 120.0


def envelope(msg_type: str, data) -> str:
    return orjson.dumps({"type": msg_type, "data": data, "server_ts": utc_iso_ms()}).decode()


@dataclass(eq=False)
class ViewerConn:
    ws: WebSocket
    session_id: str
    user_id: str | None
    wake: asyncio.Event = field(default_factory=asyncio.Event)


class Hub:
    def __init__(self) -> None:
        self.noc: set[WebSocket] = set()
        self.viewers: set[ViewerConn] = set()
        self.messages_total = 0

    @property
    def clients(self) -> int:
        return len(self.noc) + len(self.viewers)

    async def _send(self, ws: WebSocket, text: str) -> bool:
        try:
            await asyncio.wait_for(ws.send_text(text), SEND_TIMEOUT_S)
            return True
        except Exception:
            return False

    async def send_one(self, ws: WebSocket, msg_type: str, data) -> bool:
        ok = await self._send(ws, envelope(msg_type, data))
        self.messages_total += int(ok)
        return ok

    async def broadcast_noc(self, msg_type: str, data) -> None:
        if not self.noc:
            return
        text = envelope(msg_type, data)
        targets = list(self.noc)
        results = await asyncio.gather(*(self._send(ws, text) for ws in targets))
        for ws, ok in zip(targets, results):
            if not ok:
                self.noc.discard(ws)
        self.messages_total += sum(results)

    async def send_viewers(self, msg_type: str, data, *, session_id: str | None = None,
                           user_id: str | None = None) -> None:
        targets = [c for c in self.viewers
                   if (session_id is None or c.session_id == session_id)
                   and (user_id is None or c.user_id == user_id)]
        if not targets:
            return
        text = envelope(msg_type, data)
        results = await asyncio.gather(*(self._send(c.ws, text) for c in targets))
        for c, ok in zip(targets, results):
            if not ok:
                self.viewers.discard(c)
        self.messages_total += sum(results)

    def wake_user(self, user_id: str) -> None:
        for c in self.viewers:
            if c.user_id == user_id:
                c.wake.set()


class LatencyTracker:
    """Rolling 2-minute window of (WebSocket push time - batch_max_event_ts) in ms."""

    def __init__(self, window_s: float = E2E_WINDOW_S) -> None:
        self.window_s = window_s
        self.samples: deque[tuple[float, float]] = deque()
        self.last_ms: float | None = None

    def record(self, latency_ms: float) -> None:
        now = time.monotonic()
        self.last_ms = max(latency_ms, 0.0)
        self.samples.append((now, self.last_ms))
        self._trim(now)

    def _trim(self, now: float) -> None:
        while self.samples and now - self.samples[0][0] > self.window_s:
            self.samples.popleft()

    def p95(self) -> float | None:
        self._trim(time.monotonic())
        vals = sorted(v for _, v in self.samples)
        if not vals:
            return None
        return round(vals[min(len(vals) - 1, math.ceil(0.95 * len(vals)) - 1)], 1)

    @property
    def count(self) -> int:
        return len(self.samples)


def _num(d: dict, key: str) -> float | None:
    try:
        v = d.get(key)
        return None if v is None or v == "" else float(v)
    except (TypeError, ValueError):
        return None


def normalize_metrics(summary: dict, e2e_p95_ms: float | None, ws_clients: int) -> dict:
    """Map ops' metrics:summary (hash or ch:metrics payload) to the frozen /api/metrics shape."""
    events = _num(summary, "kafka_eps")
    if events is None:
        events = _num(summary, "sim_eps")
    partitions = _num(summary, "partitions")
    return {
        "events_per_s": events,
        "consumer_lag": _num(summary, "lag"),
        "e2e_p95_ms": e2e_p95_ms if e2e_p95_ms is not None else _num(summary, "e2e_p95_ms"),
        "ai_p95_ms": _num(summary, "ai_p95_ms"),
        "partitions": int(partitions) if partitions is not None else None,
        "ws_clients": ws_clients,
        "produced_total": _num(summary, "produced_total"),
        "processed_total": _num(summary, "processed_total"),
        "sim_eps": _num(summary, "sim_eps"),
        "stream_eps": _num(summary, "stream_eps"),
        "hot_writes_ps": _num(summary, "hot_writes_ps"),
        "ai_scored_ps": _num(summary, "ai_scored_ps"),
        "gold_rows": _num(summary, "gold_rows"),
        "dq_checks": summary.get("dq_checks"),
        "ts": summary.get("ts"),
    }

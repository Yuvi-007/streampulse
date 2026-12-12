"""metrics:stream writer.

* StreamingQueryListener -> input_rps, processed_rps, batch_duration_ms, end_offsets
  (per topic/partition, the format ops/main.py parses for lag), processed_total,
  batch_min_event_ts, batch_max_event_ts.
* e2e_p95_ms: p95 over a rolling 2-minute window of (Redis publish time - batch_max_event_ts).
  Using the newest event of the micro-batch (not the window start) measures the pipeline
  delay itself instead of adding up to 60 s of window duration.
"""

import json
import math
import threading
import time
from collections import deque
from datetime import datetime
from typing import Any

from pyspark.sql.streaming import StreamingQueryListener

from stream_job import TOPIC_ENGAGEMENT, TOPIC_HEARTBEAT, get_redis, utc_iso_ms

E2E_WINDOW_S = 120.0
# The fastest query per topic defines "processed" for lag and processed_total.
HOT_QUERY_TOPIC = {"q_qoe_cdn_city": TOPIC_HEARTBEAT, "q_engagement_recent": TOPIC_ENGAGEMENT}


class StreamMetrics:
    def __init__(self, cfg: dict[str, Any]) -> None:
        self.cfg = cfg
        self.lock = threading.Lock()
        self.e2e: deque[tuple[float, float]] = deque()
        self.batch_max_event_ts: str | None = None

    def record_publish(self, batch_max_event_ts: datetime, published_at: datetime) -> float:
        latency_ms = max((published_at - batch_max_event_ts).total_seconds() * 1000.0, 0.0)
        now = time.monotonic()
        with self.lock:
            self.e2e.append((now, latency_ms))
            while self.e2e and now - self.e2e[0][0] > E2E_WINDOW_S:
                self.e2e.popleft()
            self.batch_max_event_ts = utc_iso_ms(batch_max_event_ts)
            p95 = self._p95()
        get_redis(self.cfg).hset("metrics:stream", mapping={
            "e2e_p95_ms": round(p95, 1),
            "e2e_last_ms": round(latency_ms, 1),
            "batch_max_event_ts": self.batch_max_event_ts,
        })
        return latency_ms

    def _p95(self) -> float:
        vals = sorted(v for _, v in self.e2e)
        if not vals:
            return 0.0
        return vals[min(len(vals) - 1, math.ceil(0.95 * len(vals)) - 1)]


class StreamMetricsListener(StreamingQueryListener):
    def __init__(self, cfg: dict[str, Any]) -> None:
        super().__init__()
        self.cfg = cfg
        self.lock = threading.Lock()
        self.queries: dict[str, dict[str, Any]] = {}
        self.end_offsets: dict[str, dict[str, int]] = {}

    def onQueryStarted(self, event) -> None:
        print(f"[metrics] query started: {event.name} ({event.id})", flush=True)

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        print(f"[metrics] query terminated: {event.id} exception={event.exception}", flush=True)

    def onQueryProgress(self, event) -> None:
        try:
            self._on_progress(event.progress)
        except Exception as exc:  # never let a metrics hiccup kill the listener bus
            print(f"[metrics] progress handling failed: {exc!r}", flush=True)

    def _on_progress(self, p) -> None:
        name = p.name
        rows = int(p.numInputRows or 0)
        mapping: dict[str, Any] = {}
        with self.lock:
            self.queries[name] = {
                "batch_id": p.batchId,
                "input_rows": rows,
                "input_rps": round(float(p.inputRowsPerSecond or 0.0), 1),
                "processed_rps": round(float(p.processedRowsPerSecond or 0.0), 1),
                "batch_duration_ms": int(p.batchDuration or 0),
                "timestamp": p.timestamp,
            }
            topic = HOT_QUERY_TOPIC.get(name)
            if topic and p.sources:
                end = p.sources[0].endOffset
                end = json.loads(end) if isinstance(end, str) else end
                if isinstance(end, dict) and topic in end:
                    self.end_offsets[topic] = end[topic]
            hot = [self.queries[q] for q in HOT_QUERY_TOPIC if q in self.queries]
            mapping.update({
                "input_rps": round(sum(q["input_rps"] for q in hot), 1),
                "processed_rps": round(sum(q["processed_rps"] for q in hot), 1),
                "batch_duration_ms": max((q["batch_duration_ms"] for q in hot), default=0),
                "end_offsets": json.dumps(self.end_offsets),
                "queries": json.dumps(self.queries),
                "updated_at": utc_iso_ms(),
            })
        if name == "q_qoe_cdn_city":
            et = p.eventTime or {}
            if et.get("min"):
                mapping["batch_min_event_ts"] = _iso_ms(et["min"])
            if et.get("max"):
                mapping["batch_max_event_ts"] = _iso_ms(et["max"])
            if et.get("watermark"):
                mapping["watermark"] = _iso_ms(et["watermark"])

        r = get_redis(self.cfg)
        pipe = r.pipeline(transaction=False)
        pipe.hset("metrics:stream", mapping=mapping)
        if topic := HOT_QUERY_TOPIC.get(name):
            if rows:
                pipe.hincrby("metrics:stream", "processed_total", rows)
                pipe.hincrby("metrics:stream", f"processed_{topic}", rows)
        pipe.execute()


def _iso_ms(value: str) -> str:
    """Spark reports eventTime as e.g. 2026-12-13T09:15:02.123Z; normalise to exactly 3 ms digits."""
    try:
        return utc_iso_ms(datetime.fromisoformat(value.replace("Z", "+00:00")))
    except ValueError:
        return value

"""S-2: the two split QoE queries (v1.1 override #3), each with its own checkpoint.

q_qoe_cdn_city    groupBy(window 1 min, cdn_node, city) -> SET snap:qoe:cdn, snap:qoe:city,
                  PUBLISH ch:qoe, alert rule (alerts_recent.AlertEngine)
q_viewers_content groupBy(window 1 min, content_id)     -> SET snap:viewers:content, PUBLISH ch:qoe

Both run in update mode with a 30 s watermark. The micro-batch carries only the groups that
changed, so the driver keeps the latest value per (window, key) and rebuilds the full snapshot
each update. Snapshots are whole-value overwrites (never INCR), so a replay after a restart
rewrites the same numbers instead of double counting.

Reported window per key: the newest window that already spans one full heartbeat interval
(10 s) of event time, so every live session has reported at least once; until then the
previous (complete) window is shown.
"""

import json
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from alerts_recent import AlertEngine
from metrics import StreamMetrics
from stream_job import (
    HEARTBEAT_INTERVAL_MS,
    TOPIC_HEARTBEAT,
    checkpoint,
    get_redis,
    load_cdn_nodes,
    read_kafka,
    to_utc,
    utc_iso_ms,
    valid_events,
)

COVERAGE = timedelta(milliseconds=HEARTBEAT_INTERVAL_MS)
MAX_AGE = timedelta(minutes=2)  # drop keys that stopped reporting (e.g. traffic moved away)
TOP_CONTENT = 20
TITLE_RETRY_S = 60.0


class WindowCache:
    """Latest aggregate per (window_start, *key) as emitted by update mode."""

    def __init__(self) -> None:
        self.rows: dict[tuple, dict[str, Any]] = {}
        self.clock: datetime | None = None  # newest event time seen (event-time "now")

    def update(self, rows: list[dict[str, Any]], key_of: Callable[[dict], tuple]) -> datetime | None:
        batch_max = None
        for r in rows:
            self.rows[(r["window_start"],) + key_of(r)] = r
            if batch_max is None or r["max_event_ts"] > batch_max:
                batch_max = r["max_event_ts"]
        if batch_max and (self.clock is None or batch_max > self.clock):
            self.clock = batch_max
        if self.clock:
            horizon = self.clock - MAX_AGE - timedelta(minutes=1)
            self.rows = {k: v for k, v in self.rows.items() if v["window_start"] >= horizon}
        return batch_max

    def current(self) -> list[dict[str, Any]]:
        if self.clock is None:
            return []
        best: dict[tuple, dict[str, Any]] = {}
        for k, r in self.rows.items():
            key = k[1:]
            rank = (r["window_start"] <= self.clock - COVERAGE, r["window_start"])
            prev = best.get(key)
            # Prefer windows that span a full heartbeat interval; among equals, the newest.
            if prev is None or rank > (prev["window_start"] <= self.clock - COVERAGE, prev["window_start"]):
                best[key] = r
        return [r for r in best.values() if r["window_start"] >= self.clock - MAX_AGE]


def _rows(batch_df: DataFrame) -> list[dict[str, Any]]:
    out = []
    for row in batch_df.collect():
        d = row.asDict()
        d["window_start"] = to_utc(d.pop("window").start)
        d["max_event_ts"] = to_utc(d["max_event_ts"])
        out.append(d)
    return out


def _ratio(buffering_sum: int, heartbeats: int) -> float:
    return round(buffering_sum / (heartbeats * HEARTBEAT_INTERVAL_MS), 4) if heartbeats else 0.0


def _avg(total: int, n: int) -> float:
    return round(total / n, 1) if n else 0.0


# ---------------------------------------------------------------- q_qoe_cdn_city
class QoeCdnCitySink:
    def __init__(self, cfg: dict[str, Any], alerts: AlertEngine, metrics: StreamMetrics) -> None:
        self.cfg = cfg
        self.alerts = alerts
        self.metrics = metrics
        self.cache = WindowCache()
        self.lock = threading.Lock()
        coords: dict[str, list[tuple[float, float]]] = {}
        for n in load_cdn_nodes(cfg["contracts_dir"]):
            coords.setdefault(n["city"], []).append((n["lat"], n["lon"]))
        self.city_coords = {
            c: (round(sum(p[0] for p in v) / len(v), 4), round(sum(p[1] for p in v) / len(v), 4))
            for c, v in coords.items()
        }

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        rows = _rows(batch_df)
        if not rows:
            return
        with self.lock:
            batch_max = self.cache.update(rows, lambda r: (r["cdn_node"], r["city"]))
            current = self.cache.current()

        cdn = []
        city_acc: dict[str, dict[str, Any]] = {}
        for r in sorted(current, key=lambda r: r["cdn_node"]):
            ws = utc_iso_ms(r["window_start"])
            cdn.append({
                "cdn_node": r["cdn_node"],
                "city": r["city"],
                "viewers": int(r["viewers"]),
                "rebuffer_ratio": _ratio(r["buffering_sum"], r["heartbeats"]),
                "avg_bitrate_kbps": _avg(r["bitrate_sum"], r["heartbeats"]),
                "window_start": ws,
                "heartbeats": int(r["heartbeats"]),
            })
            acc = city_acc.setdefault(r["city"], {"viewers": 0, "heartbeats": 0, "buffering_sum": 0,
                                                  "bitrate_sum": 0, "window_start": ws})
            acc["viewers"] += int(r["viewers"])  # a session sits on one node, so node counts add up
            acc["heartbeats"] += int(r["heartbeats"])
            acc["buffering_sum"] += int(r["buffering_sum"])
            acc["bitrate_sum"] += int(r["bitrate_sum"])
            acc["window_start"] = max(acc["window_start"], ws)

        cities = []
        for name in sorted(city_acc):
            a = city_acc[name]
            lat, lon = self.city_coords.get(name, (None, None))
            cities.append({
                "city": name,
                "lat": lat,
                "lon": lon,
                "viewers": a["viewers"],
                "rebuffer_ratio": _ratio(a["buffering_sum"], a["heartbeats"]),
                "avg_bitrate_kbps": _avg(a["bitrate_sum"], a["heartbeats"]),
                "window_start": a["window_start"],
                "heartbeats": a["heartbeats"],
            })

        published_at = datetime.now(timezone.utc)
        message = {
            "kind": "cdn_city",
            "cdn": cdn,
            "cities": cities,
            "batch_id": batch_id,
            "batch_max_event_ts": utc_iso_ms(batch_max),
            "published_at": utc_iso_ms(published_at),
        }
        pipe = get_redis(self.cfg).pipeline(transaction=False)
        pipe.set("snap:qoe:cdn", json.dumps(cdn))
        pipe.set("snap:qoe:city", json.dumps(cities))
        pipe.publish("ch:qoe", json.dumps(message))
        pipe.execute()
        self.metrics.record_publish(batch_max, published_at)

        self.alerts.evaluate(cdn, cities)


def start_qoe_cdn_city(spark: SparkSession, cfg: dict[str, Any], alerts: AlertEngine,
                       metrics: StreamMetrics) -> StreamingQuery:
    name = "q_qoe_cdn_city"
    hb = valid_events(read_kafka(spark, cfg, TOPIC_HEARTBEAT, cfg["hot_max_offsets"]), TOPIC_HEARTBEAT)
    agg = (
        hb.withWatermark("event_ts", cfg["watermark"])
        .groupBy(F.window("event_ts", cfg["window"]), "cdn_node", "city")
        .agg(
            F.approx_count_distinct("session_id").alias("viewers"),
            F.count(F.lit(1)).alias("heartbeats"),
            F.sum("buffering_ms").cast("long").alias("buffering_sum"),
            F.sum("bitrate_kbps").cast("long").alias("bitrate_sum"),
            F.max("event_ts").alias("max_event_ts"),
        )
    )
    return (
        agg.writeStream.queryName(name)
        .outputMode("update")
        .option("checkpointLocation", checkpoint(cfg, name))
        .trigger(processingTime=cfg["hot_trigger"])
        .foreachBatch(QoeCdnCitySink(cfg, alerts, metrics))
        .start()
    )


# ---------------------------------------------------------------- q_viewers_content
class ViewersContentSink:
    def __init__(self, cfg: dict[str, Any]) -> None:
        self.cfg = cfg
        self.cache = WindowCache()
        self.lock = threading.Lock()
        self.titles: dict[str, str] = {}
        self.title_misses: dict[str, float] = {}

    def _titles(self, content_ids: list[str]) -> dict[str, str]:
        now = time.monotonic()
        todo = [c for c in content_ids
                if c not in self.titles and now - self.title_misses.get(c, -TITLE_RETRY_S) >= TITLE_RETRY_S]
        if todo:
            pipe = get_redis(self.cfg).pipeline(transaction=False)
            for c in todo:
                pipe.hget(f"catalog:{c}", "title")
            for c, title in zip(todo, pipe.execute()):
                if title:
                    self.titles[c] = title
                    self.title_misses.pop(c, None)
                else:
                    self.title_misses[c] = now  # catalog:* not loaded yet: retry later
        return {c: self.titles.get(c, c) for c in content_ids}

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        rows = _rows(batch_df)
        if not rows:
            return
        with self.lock:
            batch_max = self.cache.update(rows, lambda r: (r["content_id"],))
            current = self.cache.current()
        top = sorted(current, key=lambda r: (-r["viewers"], r["content_id"]))[:TOP_CONTENT]
        titles = self._titles([r["content_id"] for r in top])
        items = [{
            "content_id": r["content_id"],
            "title": titles[r["content_id"]],
            "viewers": int(r["viewers"]),
            "window_start": utc_iso_ms(r["window_start"]),
        } for r in top]
        message = {
            "kind": "viewers_content",
            "top_content": items,
            "batch_id": batch_id,
            "batch_max_event_ts": utc_iso_ms(batch_max),
            "published_at": utc_iso_ms(),
        }
        pipe = get_redis(self.cfg).pipeline(transaction=False)
        pipe.set("snap:viewers:content", json.dumps(items))
        pipe.publish("ch:qoe", json.dumps(message))
        pipe.execute()


def start_viewers_content(spark: SparkSession, cfg: dict[str, Any]) -> StreamingQuery:
    name = "q_viewers_content"
    hb = valid_events(read_kafka(spark, cfg, TOPIC_HEARTBEAT, cfg["hot_max_offsets"]), TOPIC_HEARTBEAT)
    agg = (
        hb.withWatermark("event_ts", cfg["watermark"])
        .groupBy(F.window("event_ts", cfg["window"]), "content_id")
        .agg(
            F.approx_count_distinct("session_id").alias("viewers"),
            F.max("event_ts").alias("max_event_ts"),
        )
    )
    return (
        agg.writeStream.queryName(name)
        .outputMode("update")
        .option("checkpointLocation", checkpoint(cfg, name))
        .trigger(processingTime=cfg["hot_trigger"])
        .foreachBatch(ViewersContentSink(cfg))
        .start()
    )

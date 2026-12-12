"""S-3: QoE alert rule + q_engagement_recent.

Alert rule (PROJECT_RULES section 7): a cdn_node or city whose current window has
rebuffer_ratio > 0.02 AND >= 200 heartbeats for 2 consecutive updates -> one open alert
(no duplicates while open). Closes after 2 consecutive updates below 0.02.
Redis hash `alerts:active` is keyed `{scope}:{target}` (v1.1 override #5), so a city alert
(`city:Pune`) never overwrites a node alert (`cdn_node:PUN-01`).
"""

import json
import threading
import time
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from stream_job import (
    TOPIC_ALERTS,
    TOPIC_ENGAGEMENT,
    checkpoint,
    get_producer,
    get_redis,
    load_cdn_nodes,
    read_kafka,
    utc_iso_ms,
    valid_events,
)

ALERT_RATIO = 0.02
HEALTHY_RATIO = 0.01
MIN_HEARTBEATS = 200
CONSECUTIVE = 2
RECENT_TTL_S = 900


class AlertEngine:
    def __init__(self, cfg: dict[str, Any]) -> None:
        self.cfg = cfg
        self.lock = threading.Lock()
        nodes = load_cdn_nodes(cfg["contracts_dir"])
        self.node_region = {n["cdn_node"]: n["region"] for n in nodes}
        self.city_region = {n["city"]: n["region"] for n in nodes}
        self.above: dict[str, int] = {}
        self.below: dict[str, int] = {}
        # Re-adopt alerts that were open before a restart so they are not raised twice (drill D2).
        self.open: dict[str, dict[str, Any]] = {}
        for key, raw in get_redis(cfg).hgetall("alerts:active").items():
            try:
                self.open[key] = json.loads(raw)
            except ValueError:
                pass

    def _suggest(self, scope: str, target: str, nodes: list[dict[str, Any]]) -> str | None:
        region = self.node_region.get(target) if scope == "cdn_node" else self.city_region.get(target)
        candidates = [
            n for n in nodes
            if n["rebuffer_ratio"] < HEALTHY_RATIO
            and (n["cdn_node"] != target if scope == "cdn_node" else n["city"] != target)
        ]
        # Same region first (PUN -> MUM-01/MUM-02), then the lowest load.
        candidates.sort(key=lambda n: (self.node_region.get(n["cdn_node"]) != region, n["viewers"]))
        return candidates[0]["cdn_node"] if candidates else None

    def evaluate(self, nodes: list[dict[str, Any]], cities: list[dict[str, Any]]) -> None:
        """Called once per q_qoe_cdn_city update with the current snapshot rows."""
        raised_at = utc_iso_ms()
        changed: list[dict[str, Any]] = []
        with self.lock:
            for scope, rows, field in (("cdn_node", nodes, "cdn_node"), ("city", cities, "city")):
                for row in rows:
                    target = row[field]
                    key = f"{scope}:{target}"
                    ratio = row["rebuffer_ratio"]
                    if ratio > ALERT_RATIO and row["heartbeats"] >= MIN_HEARTBEATS:
                        self.above[key] = self.above.get(key, 0) + 1
                        self.below[key] = 0
                    elif ratio <= ALERT_RATIO:
                        self.below[key] = self.below.get(key, 0) + 1
                        self.above[key] = 0
                    else:  # breaching ratio on too few heartbeats: no evidence either way
                        continue

                    if key not in self.open and self.above[key] >= CONSECUTIVE:
                        ws = row["window_start"]
                        alert = {
                            "alert_id": f"A-{target}-{ws[0:4]}{ws[5:7]}{ws[8:10]}{ws[11:13]}{ws[14:16]}",
                            "scope": scope,
                            "target": target,
                            "window_start": ws,
                            "rebuffer_ratio": ratio,
                            "viewers": row["viewers"],
                            "suggested_target": self._suggest(scope, target, nodes),
                            "status": "open",
                            "raised_at": raised_at,
                        }
                        self.open[key] = alert
                        changed.append(alert)
                    elif key in self.open and self.below[key] >= CONSECUTIVE:
                        changed.append({**self.open.pop(key), "status": "closed", "rebuffer_ratio": ratio,
                                        "viewers": row["viewers"], "closed_at": raised_at})

        if not changed:
            return
        pipe = get_redis(self.cfg).pipeline(transaction=False)
        producer = get_producer(self.cfg)
        for alert in changed:
            key = f"{alert['scope']}:{alert['target']}"
            payload = json.dumps(alert)
            if alert["status"] == "open":
                pipe.hset("alerts:active", key, payload)
            else:
                pipe.hdel("alerts:active", key)
            pipe.publish("ch:alerts", payload)
            producer.produce(TOPIC_ALERTS, key=alert["target"], value=payload)
            print(f"[alerts] {alert['status']:6s} {key} ratio={alert['rebuffer_ratio']:.4f} "
                  f"suggested={alert.get('suggested_target')}", flush=True)
        pipe.execute()
        producer.flush(5)


# ---------------------------------------------------------------- q_engagement_recent
def _write_recent(batch_df: DataFrame, batch_id: int, cfg: dict[str, Any]) -> None:
    rows = batch_df.select("user_id", "content_id", "action", F.unix_millis("event_ts").alias("ts_ms")).collect()
    if not rows:
        return
    cutoff = int(time.time() * 1000) - RECENT_TTL_S * 1000
    by_user: dict[str, dict[str, int]] = {}
    for row in rows:
        if row.ts_ms < cutoff:
            continue
        members = by_user.setdefault(f"recent:{row.user_id}", {})
        member = f"{row.content_id}|{row.action}"
        members[member] = max(members.get(member, 0), int(row.ts_ms))
    if not by_user:
        return
    pipe = get_redis(cfg).pipeline(transaction=False)
    for key, members in by_user.items():
        # ZADD with the event's own epoch ms is idempotent: a replayed batch rewrites the same score.
        pipe.zadd(key, members, gt=True)
        pipe.zremrangebyscore(key, "-inf", cutoff)
        pipe.expire(key, RECENT_TTL_S)
    pipe.execute()


def start_engagement_recent(spark: SparkSession, cfg: dict[str, Any]) -> StreamingQuery:
    name = "q_engagement_recent"
    events = valid_events(read_kafka(spark, cfg, TOPIC_ENGAGEMENT, cfg["hot_max_offsets"]), TOPIC_ENGAGEMENT)
    return (
        events.writeStream.queryName(name)
        .option("checkpointLocation", checkpoint(cfg, name))
        .trigger(processingTime=cfg["hot_trigger"])
        .foreachBatch(lambda df, bid: _write_recent(df, bid, cfg))
        .start()
    )

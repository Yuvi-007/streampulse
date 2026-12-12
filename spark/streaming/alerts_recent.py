import json
import os
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
import redis


def _redis() -> redis.Redis:
    return redis.Redis(
        host=os.getenv("REDIS_HOST", "redis"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        password=os.getenv("REDIS_PASSWORD") or None,
        decode_responses=True,
    )


def handle_alerts_batch(batch_df: DataFrame, batch_id: int, scope: str, threshold: float = 0.02):
    rows = batch_df.collect()
    if not rows:
        return
    r = _redis()
    pipe = r.pipeline()
    for row in rows:
        d = row.asDict(recursive=True)
        ratio = float(d["avg_rebuffer_ratio"] or 0.0)
        target = d["target"]
        alert_key = f"{scope}:{target}"
        if ratio > threshold:
            payload = json.dumps({
                "alert_key": alert_key,
                "scope": scope,
                "target": target,
                "rebuffer_ratio": round(ratio, 6),
                "threshold": threshold,
                "window_end_utc_ms": d["window_end_utc_ms"],
                "batch_id": batch_id,
            })
            pipe.hset("alerts:active", alert_key, payload)
            pipe.publish("ch:alerts", payload)
        else:
            pipe.hdel("alerts:active", alert_key)
    pipe.execute()


def handle_recent_engagement_batch(batch_df: DataFrame, batch_id: int):
    rows = batch_df.collect()
    if not rows:
        return
    r = _redis()
    pipe = r.pipeline()
    for row in rows:
        d = row.asDict(recursive=True)
        user_id = d["user_id"]
        content_id = d["content_id"]
        action = d["action"]
        if user_id and content_id and action:
            key = f"recent:{user_id}"
            entry = f"{content_id}|{action}"
            pipe.lrem(key, 0, entry)
            pipe.lpush(key, entry)
            pipe.ltrim(key, 0, 19)
    pipe.execute()


def start_alerts_and_recent_queries(events_df: DataFrame, checkpoint_base: str):
    win_agg = (
        events_df.groupBy(
            F.window(F.col("event_ts"), "15 seconds", "5 seconds").alias("w"),
            F.col("cdn_node"),
            F.col("city"),
        )
        .agg(F.avg("rebuffer_ratio").alias("avg_rebuffer_ratio"))
        .withColumn("window_end_utc_ms", F.date_format(F.col("w.end"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"))
    )

    node_alerts = win_agg.select(F.col("cdn_node").alias("target"), "avg_rebuffer_ratio", "window_end_utc_ms")
    city_alerts = win_agg.select(F.col("city").alias("target"), "avg_rebuffer_ratio", "window_end_utc_ms")

    q_alert_node = (
        node_alerts.writeStream.outputMode("update")
        .option("checkpointLocation", f"{checkpoint_base}/q_alert_node")
        .queryName("q_alert_cdn_node")
        .foreachBatch(lambda df, bid: handle_alerts_batch(df, bid, "cdn_node", 0.02))
        .start()
    )

    q_alert_city = (
        city_alerts.writeStream.outputMode("update")
        .option("checkpointLocation", f"{checkpoint_base}/q_alert_city")
        .queryName("q_alert_city")
        .foreachBatch(lambda df, bid: handle_alerts_batch(df, bid, "city", 0.02))
        .start()
    )

    recent_df = (
        events_df.filter(
            (F.col("event_type") == "engagement_event")
            & F.col("user_id").isNotNull()
            & F.col("content_id").isNotNull()
            & F.col("action").isNotNull()
        )
        .select("user_id", "content_id", "action", "event_ts_utc_ms")
    )

    q_recent = (
        recent_df.writeStream.outputMode("append")
        .option("checkpointLocation", f"{checkpoint_base}/q_engagement_recent")
        .queryName("q_engagement_recent")
        .foreachBatch(handle_recent_engagement_batch)
        .start()
    )

    return q_alert_node, q_alert_city, q_recent

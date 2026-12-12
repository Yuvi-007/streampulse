import json
import os
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
import redis


def get_redis_client() -> redis.Redis:
    return redis.Redis(
        host=os.getenv("REDIS_HOST", "redis"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        password=os.getenv("REDIS_PASSWORD") or None,
        decode_responses=True,
    )


def publish_qoe_batch(batch_df: DataFrame, batch_id: int, scope: str, hash_key: str):
    rows = batch_df.collect()
    if not rows:
        return
    r = get_redis_client()
    pipe = r.pipeline()
    for row in rows:
        d = row.asDict(recursive=True)
        field = d["target"]
        payload = json.dumps({
            "scope": scope,
            "target": field,
            "window_start_utc_ms": d["window_start_utc_ms"],
            "window_end_utc_ms": d["window_end_utc_ms"],
            "avg_rebuffer_ratio": round(float(d["avg_rebuffer_ratio"] or 0.0), 6),
            "avg_bitrate_kbps": round(float(d["avg_bitrate_kbps"] or 0.0), 2),
            "event_count": int(d["event_count"] or 0),
            "batch_id": batch_id,
        })
        pipe.hset(hash_key, field, payload)
        pipe.publish("ch:qoe", payload)
    pipe.execute()


def publish_viewers_batch(batch_df: DataFrame, batch_id: int):
    rows = batch_df.collect()
    if not rows:
        return
    r = get_redis_client()
    pipe = r.pipeline()
    for row in rows:
        d = row.asDict(recursive=True)
        content_id = d["content_id"]
        payload = json.dumps({
            "content_id": content_id,
            "window_start_utc_ms": d["window_start_utc_ms"],
            "window_end_utc_ms": d["window_end_utc_ms"],
            "active_viewers": int(d["active_viewers"] or 0),
            "batch_id": batch_id,
        })
        pipe.hset("snap:viewers:content", content_id, payload)
        pipe.publish("ch:qoe", payload)
    pipe.execute()


def start_qoe_and_viewers_queries(events_df: DataFrame, checkpoint_base: str):
    qoe_base = (
        events_df.groupBy(
            F.window(F.col("event_ts"), "15 seconds", "5 seconds").alias("w"),
            F.col("cdn_node"),
            F.col("city"),
        )
        .agg(
            F.avg("rebuffer_ratio").alias("avg_rebuffer_ratio"),
            F.avg("bitrate_kbps").alias("avg_bitrate_kbps"),
            F.count("*").alias("event_count"),
        )
        .withColumn("window_start_utc_ms", F.date_format(F.col("w.start"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"))
        .withColumn("window_end_utc_ms", F.date_format(F.col("w.end"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"))
    )

    cdn_df = qoe_base.groupBy("window_start_utc_ms", "window_end_utc_ms", F.col("cdn_node").alias("target")).agg(
        F.avg("avg_rebuffer_ratio").alias("avg_rebuffer_ratio"),
        F.avg("avg_bitrate_kbps").alias("avg_bitrate_kbps"),
        F.sum("event_count").alias("event_count"),
    )

    city_df = qoe_base.groupBy("window_start_utc_ms", "window_end_utc_ms", F.col("city").alias("target")).agg(
        F.avg("avg_rebuffer_ratio").alias("avg_rebuffer_ratio"),
        F.avg("avg_bitrate_kbps").alias("avg_bitrate_kbps"),
        F.sum("event_count").alias("event_count"),
    )

    viewers_df = (
        events_df.filter(F.col("content_id").isNotNull())
        .groupBy(
            F.window(F.col("event_ts"), "15 seconds", "5 seconds").alias("w"),
            F.col("content_id"),
        )
        .agg(F.approx_count_distinct("user_id").alias("active_viewers"))
        .withColumn("window_start_utc_ms", F.date_format(F.col("w.start"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"))
        .withColumn("window_end_utc_ms", F.date_format(F.col("w.end"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"))
        .select("window_start_utc_ms", "window_end_utc_ms", "content_id", "active_viewers")
    )

    q_qoe_cdn = (
        cdn_df.writeStream.outputMode("update")
        .option("checkpointLocation", f"{checkpoint_base}/q_qoe_cdn")
        .queryName("q_qoe_cdn_city_node")
        .foreachBatch(lambda df, bid: publish_qoe_batch(df, bid, "cdn_node", "snap:qoe:cdn"))
        .start()
    )

    q_qoe_city = (
        city_df.writeStream.outputMode("update")
        .option("checkpointLocation", f"{checkpoint_base}/q_qoe_city")
        .queryName("q_qoe_cdn_city_area")
        .foreachBatch(lambda df, bid: publish_qoe_batch(df, bid, "city", "snap:qoe:city"))
        .start()
    )

    q_viewers = (
        viewers_df.writeStream.outputMode("update")
        .option("checkpointLocation", f"{checkpoint_base}/q_viewers_content")
        .queryName("q_viewers_content")
        .foreachBatch(publish_viewers_batch)
        .start()
    )

    return q_qoe_cdn, q_qoe_city, q_viewers

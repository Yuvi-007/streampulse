"""StreamPulse PySpark streaming job (L3 & L5 inside spark/)."""

import json
import os
from datetime import datetime, timezone
from typing import Any

import redis
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


def utc_iso_ms(dt: datetime | None = None) -> str:
    now = dt.astimezone(timezone.utc) if dt else datetime.now(timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def get_config() -> dict[str, Any]:
    return {
        "kafka_bootstrap": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092"),
        "kafka_topics": os.getenv("SPARK_KAFKA_TOPICS", "playback_events,engagement_event"),
        "redis_host": os.getenv("REDIS_HOST", "redis"),
        "redis_port": int(os.getenv("REDIS_PORT", "6379")),
        "redis_password": os.getenv("REDIS_PASSWORD") or None,
        "checkpoint_dir": os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints"),
        "watermark_delay": os.getenv("SPARK_WATERMARK_DELAY", "15 seconds"),
        "window_duration": os.getenv("SPARK_WINDOW_DURATION", "10 seconds"),
        "slide_duration": os.getenv("SPARK_SLIDE_DURATION", "5 seconds"),
    }


def build_spark_session(cfg: dict[str, Any]) -> SparkSession:
    os.environ.setdefault("TZ", "UTC")
    return (
        SparkSession.builder.appName("streampulse-stream-etl")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )


def build_redis_client(cfg: dict[str, Any]) -> redis.Redis:
    return redis.Redis(
        host=cfg["redis_host"],
        port=cfg["redis_port"],
        password=cfg["redis_password"],
        decode_responses=True,
    )


def event_schema() -> StructType:
    # TODO: Confirm exact optional/required fields against contracts/ if extra fields are added.
    return StructType(
        [
            StructField("event_ts", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("session_id", StringType(), True),
            StructField("content_id", StringType(), True),
            StructField("action", StringType(), True),
            StructField("cdn_node", StringType(), True),
            StructField("city", StringType(), True),
            StructField("bitrate_kbps", DoubleType(), True),
            StructField("rebuffer_ms", IntegerType(), True),
            StructField("startup_ms", IntegerType(), True),
        ]
    )


def read_parsed_stream(spark: SparkSession, cfg: dict[str, Any]) -> DataFrame:
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg["kafka_bootstrap"])
        .option("subscribe", cfg["kafka_topics"])
        .option("startingOffsets", "latest")
        .load()
    )
    parsed = (
        raw.selectExpr("CAST(value AS STRING) AS json_str", "timestamp AS kafka_ts")
        .withColumn("payload", F.from_json(F.col("json_str"), event_schema()))
        .select(
            F.coalesce(
                F.to_timestamp(F.col("payload.event_ts")),
                F.col("kafka_ts"),
            ).alias("event_time"),
            F.col("payload.user_id").alias("user_id"),
            F.col("payload.session_id").alias("session_id"),
            F.col("payload.content_id").alias("content_id"),
            F.col("payload.action").alias("action"),
            F.col("payload.cdn_node").alias("cdn_node"),
            F.col("payload.city").alias("city"),
            F.col("payload.bitrate_kbps").alias("bitrate_kbps"),
            F.col("payload.rebuffer_ms").alias("rebuffer_ms"),
            F.col("payload.startup_ms").alias("startup_ms"),
        )
        .filter(F.col("event_time").isNotNull())
    )
    return parsed


def write_qoe_batch(batch_df: DataFrame, batch_id: int, cfg: dict[str, Any]) -> None:
    rows = batch_df.collect()
    if not rows:
        return
    r = build_redis_client(cfg)
    pipe = r.pipeline()
    emitted_at = utc_iso_ms()

    for row in rows:
        d = row.asDict(recursive=True)
        win = d.get("window") or {}
        win_start = win.get("start").astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z" if win.get("start") else emitted_at
        win_end = win.get("end").astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z" if win.get("end") else emitted_at
        cdn_node = d.get("cdn_node") or "UNKNOWN"
        city = d.get("city") or "UNKNOWN"
        avg_bitrate = float(d.get("avg_bitrate_kbps") or 0.0)
        avg_rebuffer = float(d.get("avg_rebuffer_ms") or 0.0)
        events_cnt = int(d.get("events_count") or 0)

        qoe_msg = {
            "batch_id": batch_id,
            "window_start": win_start,
            "window_end": win_end,
            "cdn_node": cdn_node,
            "city": city,
            "avg_bitrate_kbps": round(avg_bitrate, 2),
            "avg_rebuffer_ms": round(avg_rebuffer, 2),
            "events_count": events_cnt,
            "updated_at": emitted_at,
        }
        qoe_json = json.dumps(qoe_msg)
        pipe.hset("snap:qoe:cdn", cdn_node, qoe_json)
        pipe.hset("snap:qoe:city", city, qoe_json)
        pipe.publish("ch:qoe", qoe_json)

        # TODO: Confirm alert thresholds with team spec/Yuvraj; key alerts:active by {scope}:{target}.
        if avg_rebuffer >= 1500.0 or (avg_bitrate > 0 and avg_bitrate < 800.0):
            for scope, target in [("cdn_node", cdn_node), ("city", city)]:
                alert_key = f"{scope}:{target}"
                alert_payload = {
                    "alert_key": alert_key,
                    "scope": scope,
                    "target": target,
                    "window_start": win_start,
                    "window_end": win_end,
                    "avg_bitrate_kbps": round(avg_bitrate, 2),
                    "avg_rebuffer_ms": round(avg_rebuffer, 2),
                    "updated_at": emitted_at,
                }
                alert_json = json.dumps(alert_payload)
                pipe.hset("alerts:active", alert_key, alert_json)
                pipe.publish("ch:alerts", alert_json)

    pipe.execute()


def write_viewers_batch(batch_df: DataFrame, batch_id: int, cfg: dict[str, Any]) -> None:
    rows = batch_df.collect()
    if not rows:
        return
    r = build_redis_client(cfg)
    pipe = r.pipeline()
    emitted_at = utc_iso_ms()

    for row in rows:
        d = row.asDict(recursive=True)
        win = d.get("window") or {}
        win_start = win.get("start").astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z" if win.get("start") else emitted_at
        win_end = win.get("end").astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z" if win.get("end") else emitted_at
        content_id = d.get("content_id") or "UNKNOWN"
        active_viewers = int(d.get("active_viewers") or 0)

        snap_payload = {
            "batch_id": batch_id,
            "window_start": win_start,
            "window_end": win_end,
            "content_id": content_id,
            "active_viewers": active_viewers,
            "updated_at": emitted_at,
        }
        pipe.hset("snap:viewers:content", content_id, json.dumps(snap_payload))

        user_id = d.get("user_id")
        action = d.get("action")
        if user_id and content_id and action:
            # Format strictly: recent:{user_id} -> content_id|action (with UTC ISO-8601 ms timestamp metadata).
            entry = f"{content_id}|{action}"
            recent_key = f"recent:{user_id}"
            pipe.lpush(recent_key, entry)
            pipe.ltrim(recent_key, 0, 19)
            pipe.hset(f"recent_ts:{user_id}", entry, emitted_at)

    pipe.execute()


def start_qoe_cdn_city_query(df: DataFrame, cfg: dict[str, Any], checkpoint_dir: str):
    agg = (
        df.filter(F.col("cdn_node").isNotNull() & F.col("city").isNotNull())
        .withWatermark("event_time", cfg["watermark_delay"])
        .groupBy(
            F.window(F.col("event_time"), cfg["window_duration"], cfg["slide_duration"]),
            F.col("cdn_node"),
            F.col("city"),
        )
        .agg(
            F.avg("bitrate_kbps").alias("avg_bitrate_kbps"),
            F.avg("rebuffer_ms").alias("avg_rebuffer_ms"),
            F.count("*").alias("events_count"),
        )
    )
    return (
        agg.writeStream.outputMode("update")
        .option("checkpointLocation", checkpoint_dir)
        .foreachBatch(lambda batch_df, batch_id: write_qoe_batch(batch_df, batch_id, cfg))
        .start()
    )


def start_viewers_content_query(df: DataFrame, cfg: dict[str, Any], checkpoint_dir: str):
    agg = (
        df.filter(F.col("content_id").isNotNull())
        .withWatermark("event_time", cfg["watermark_delay"])
        .groupBy(
            F.window(F.col("event_time"), cfg["window_duration"], cfg["slide_duration"]),
            F.col("content_id"),
        )
        .agg(
            F.approx_count_distinct("user_id").alias("active_viewers"),
            F.first("user_id", ignorenulls=True).alias("user_id"),
            F.first("action", ignorenulls=True).alias("action"),
        )
    )
    return (
        agg.writeStream.outputMode("update")
        .option("checkpointLocation", checkpoint_dir)
        .foreachBatch(lambda batch_df, batch_id: write_viewers_batch(batch_df, batch_id, cfg))
        .start()
    )


def main() -> None:
    os.environ.setdefault("TZ", "UTC")
    cfg = get_config()
    ckpt_root = cfg["checkpoint_dir"]
    spark = build_spark_session(cfg)
    parsed = read_parsed_stream(spark, cfg)
    try:
        start_qoe_cdn_city_query(parsed, cfg, f"{ckpt_root}/q_qoe_cdn_city")
        start_viewers_content_query(parsed, cfg, f"{ckpt_root}/q_viewers_content")
        spark.streams.awaitAnyTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

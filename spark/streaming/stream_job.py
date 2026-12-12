"""Shared plumbing for the streaming layer: config, Spark session, Kafka sources,
contract schemas, validation, and the driver-side Redis / Kafka clients."""

import json
import os
from datetime import datetime, timezone
from functools import lru_cache
from typing import Any

import redis
from confluent_kafka import Producer
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

TOPIC_HEARTBEAT = "player_heartbeat"
TOPIC_ENGAGEMENT = "engagement_event"
TOPIC_ALERTS = "qoe_alerts"
TOPIC_DLQ = "dead_letter"

BITRATE_LADDER = [400, 800, 1500, 3000, 6000]
HEARTBEAT_EVENTS = ["start", "heartbeat", "buffer_start", "buffer_end", "bitrate_change", "stop"]
DEVICES = ["android", "ios", "web", "smart_tv"]
ACTIONS = ["like", "share", "watchlist", "search", "click_recommendation"]
HEARTBEAT_INTERVAL_MS = 10_000

ISO_MS_PATTERN = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
CORRUPT_COL = "_corrupt_record"


# ---------------------------------------------------------------- time helpers
def utc_iso_ms(dt: datetime | None = None) -> str:
    dt = (dt or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def to_utc(dt: datetime) -> datetime:
    """Spark hands back naive datetimes in the session time zone (UTC)."""
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def iso_ms_col(col: Column) -> Column:
    return F.date_format(col, ISO_MS_PATTERN)


# ---------------------------------------------------------------- config
def get_config() -> dict[str, Any]:
    return {
        "master": os.getenv("SPARK_MASTER", "local[6]"),
        "driver_memory": os.getenv("SPARK_DRIVER_MEMORY", "3g"),
        "kafka_bootstrap": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9092,kafka3:9092"),
        "kafka_package": os.getenv("SPARK_KAFKA_PACKAGE", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7"),
        "ivy_dir": os.getenv("SPARK_IVY_DIR", "/home/spark/.ivy2"),
        "starting_offsets": os.getenv("SPARK_STARTING_OFFSETS", "latest"),
        "redis_host": os.getenv("REDIS_HOST", "redis"),
        "redis_port": int(os.getenv("REDIS_PORT", "6379")),
        "contracts_dir": os.getenv("CONTRACTS_DIR", "/contracts"),
        "lake_root": os.getenv("SPARK_LAKE_ROOT", "/data/lake").rstrip("/"),
        "checkpoint_root": os.getenv("SPARK_CHECKPOINT_ROOT", "/data/checkpoints").rstrip("/"),
        "hot_trigger": os.getenv("SPARK_HOT_TRIGGER", "2 seconds"),
        "bronze_trigger": os.getenv("SPARK_BRONZE_TRIGGER", "30 seconds"),
        "hot_max_offsets": int(os.getenv("SPARK_HOT_MAX_OFFSETS", "30000")),
        "bronze_max_offsets": int(os.getenv("SPARK_BRONZE_MAX_OFFSETS", "250000")),
        "window": os.getenv("SPARK_QOE_WINDOW", "1 minute"),
        "watermark": os.getenv("SPARK_WATERMARK", "30 seconds"),
        "shuffle_partitions": os.getenv("SPARK_SHUFFLE_PARTITIONS", "6"),
    }


@lru_cache(maxsize=1)
def load_cdn_nodes(contracts_dir: str) -> tuple[dict[str, Any], ...]:
    with open(os.path.join(contracts_dir, "cities.json"), encoding="utf-8") as fh:
        return tuple(json.load(fh)["cdn_nodes"])


def build_spark_session(cfg: dict[str, Any], app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master(cfg["master"])
        .config("spark.driver.memory", cfg["driver_memory"])
        .config("spark.jars.packages", cfg["kafka_package"])
        .config("spark.jars.ivy", cfg["ivy_dir"])
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.sql.shuffle.partitions", cfg["shuffle_partitions"])
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.ui.port", os.getenv("SPARK_UI_PORT", "4040"))
        .getOrCreate()
    )


# ---------------------------------------------------------------- contract schemas
HEARTBEAT_SCHEMA = StructType([
    StructField("session_id", StringType()),
    StructField("user_id", StringType()),
    StructField("content_id", StringType()),
    StructField("cdn_node", StringType()),
    StructField("city", StringType()),
    StructField("device", StringType()),
    StructField("bitrate_kbps", IntegerType()),
    StructField("buffering_ms", IntegerType()),
    StructField("dropped_frames", IntegerType()),
    StructField("event", StringType()),
    StructField("timestamp", StringType()),
    StructField(CORRUPT_COL, StringType()),
])

ENGAGEMENT_SCHEMA = StructType([
    StructField("user_id", StringType()),
    StructField("content_id", StringType()),
    StructField("action", StringType()),
    StructField("query_text", StringType()),
    StructField("timestamp", StringType()),
    StructField(CORRUPT_COL, StringType()),
])

HEARTBEAT_FIELDS = [f.name for f in HEARTBEAT_SCHEMA.fields if f.name != CORRUPT_COL]
ENGAGEMENT_FIELDS = [f.name for f in ENGAGEMENT_SCHEMA.fields if f.name != CORRUPT_COL]
ENGAGEMENT_REQUIRED = ["user_id", "content_id", "action", "timestamp"]


def parse_ts(col: Column) -> Column:
    return F.coalesce(F.to_timestamp(col, "yyyy-MM-dd'T'HH:mm:ss.SSSX"), F.to_timestamp(col))


def read_kafka(spark: SparkSession, cfg: dict[str, Any], topic: str, max_offsets: int) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg["kafka_bootstrap"])
        .option("subscribe", topic)
        .option("startingOffsets", cfg["starting_offsets"])
        .option("maxOffsetsPerTrigger", max_offsets)
        # A killed broker must not stop the job (drill D1); RF 3 keeps the data.
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_with_errors(raw: DataFrame, topic: str) -> DataFrame:
    """Parse the Kafka value and tag every row with error_reason (null = valid)."""
    is_hb = topic == TOPIC_HEARTBEAT
    schema = HEARTBEAT_SCHEMA if is_hb else ENGAGEMENT_SCHEMA
    fields = HEARTBEAT_FIELDS if is_hb else ENGAGEMENT_FIELDS
    required = HEARTBEAT_FIELDS if is_hb else ENGAGEMENT_REQUIRED

    df = (
        raw.select(
            F.col("value").cast("string").alias("raw_payload"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .withColumn("d", F.from_json("raw_payload", schema, {"columnNameOfCorruptRecord": CORRUPT_COL}))
        .select("raw_payload", "kafka_partition", "kafka_offset", "d.*")
        .withColumn("event_ts", parse_ts(F.col("timestamp")))
    )

    all_null = F.lit(True)
    for f in fields:
        all_null = all_null & F.col(f).isNull()
    parse_error = F.col(CORRUPT_COL).isNotNull() | all_null
    missing = F.col("event_ts").isNull()
    for f in required:
        missing = missing | F.col(f).isNull()

    if is_hb:
        out_of_range = (
            ~F.col("bitrate_kbps").isin(BITRATE_LADDER)
            | ~F.col("buffering_ms").between(0, 10_000)
            | (F.col("dropped_frames") < 0)
            | ~F.col("event").isin(HEARTBEAT_EVENTS)
            | ~F.col("device").isin(DEVICES)
        )
    else:
        out_of_range = ~F.col("action").isin(ACTIONS)

    return df.withColumn(
        "error_reason",
        F.when(parse_error, F.lit("JSON_PARSE_ERROR"))
        .when(missing, F.lit("MISSING_FIELD"))
        .when(out_of_range, F.lit("OUT_OF_RANGE")),
    )


def valid_events(raw: DataFrame, topic: str) -> DataFrame:
    fields = HEARTBEAT_FIELDS if topic == TOPIC_HEARTBEAT else ENGAGEMENT_FIELDS
    return parse_with_errors(raw, topic).filter(F.col("error_reason").isNull()).select(*fields, "event_ts")


# ---------------------------------------------------------------- driver-side clients
_redis: redis.Redis | None = None
_producer: Producer | None = None


def get_redis(cfg: dict[str, Any]) -> redis.Redis:
    global _redis
    if _redis is None:
        _redis = redis.Redis(host=cfg["redis_host"], port=cfg["redis_port"], decode_responses=True,
                             socket_timeout=5, socket_connect_timeout=5, health_check_interval=30)
    return _redis


def get_producer(cfg: dict[str, Any]) -> Producer:
    global _producer
    if _producer is None:
        _producer = Producer({
            "bootstrap.servers": cfg["kafka_bootstrap"],
            "client.id": "spark-stream",
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 20,
            "compression.type": "lz4",
            "batch.size": 65536,
        })
    return _producer


def checkpoint(cfg: dict[str, Any], query_name: str) -> str:
    return f"{cfg['checkpoint_root']}/{query_name}"

import os
from datetime import datetime, timezone
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType


def utc_now_ms_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def load_spark_env() -> dict:
    return {
        "kafka_bootstrap": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9092,kafka3:9092"),
        "input_topics": os.getenv("SPARK_INPUT_TOPICS", "heartbeat,engagement_event"),
        "dlq_topic": os.getenv("SPARK_DLQ_TOPIC", "dlq_events"),
        "checkpoint_base": os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/checkpoints/spark"),
        "bronze_path": os.getenv("SPARK_BRONZE_PATH", "/data/bronze"),
    }


EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_ts_utc", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("content_id", StringType(), True),
    StructField("cdn_node", StringType(), True),
    StructField("city", StringType(), True),
    StructField("action", StringType(), True),
    StructField("rebuffer_ratio", DoubleType(), True),
    StructField("bitrate_kbps", LongType(), True),
    StructField("watch_ms", LongType(), True),
])


def split_valid_and_dlq(raw_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    parsed = (
        raw_df.selectExpr("CAST(key AS STRING) AS kafka_key", "CAST(value AS STRING) AS raw_json", "timestamp AS kafka_ts")
        .withColumn("data", F.from_json(F.col("raw_json"), EVENT_SCHEMA))
        .withColumn(
            "event_ts",
            F.coalesce(
                F.to_timestamp(F.col("data.event_ts_utc"), "yyyy-MM-dd'T'HH:mm:ss.SSSX"),
                F.to_timestamp(F.col("data.event_ts_utc")),
                F.col("kafka_ts"),
            ),
        )
        .withColumn("event_ts_utc_ms", F.date_format(F.col("event_ts"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"))
    )

    is_valid = (
        F.col("data").isNotNull()
        & F.col("data.event_type").isNotNull()
        & F.col("event_ts").isNotNull()
        & ((F.col("data.rebuffer_ratio").isNull()) | (F.col("data.rebuffer_ratio") >= 0.0))
    )

    valid_df = (
        parsed.filter(is_valid)
        .withWatermark("event_ts", "30 seconds")
        .select(
            F.col("data.event_id").alias("event_id"),
            F.col("data.event_type").alias("event_type"),
            F.col("event_ts").alias("event_ts"),
            F.col("event_ts_utc_ms").alias("event_ts_utc_ms"),
            F.col("data.user_id").alias("user_id"),
            F.col("data.session_id").alias("session_id"),
            F.col("data.content_id").alias("content_id"),
            F.coalesce(F.col("data.cdn_node"), F.lit("UNKNOWN")).alias("cdn_node"),
            F.coalesce(F.col("data.city"), F.lit("UNKNOWN")).alias("city"),
            F.col("data.action").alias("action"),
            F.coalesce(F.col("data.rebuffer_ratio"), F.lit(0.0)).alias("rebuffer_ratio"),
            F.coalesce(F.col("data.bitrate_kbps"), F.lit(0)).alias("bitrate_kbps"),
            F.coalesce(F.col("data.watch_ms"), F.lit(0)).alias("watch_ms"),
        )
    )

    dlq_df = (
        parsed.filter(~is_valid)
        .select(
            F.coalesce(F.col("kafka_key"), F.lit("dlq")).cast("binary").alias("key"),
            F.to_json(
                F.struct(
                    F.col("raw_json"),
                    F.lit("schema_or_timestamp_validation_failed").alias("reason"),
                    F.lit(utc_now_ms_iso()).alias("failed_at_utc_ms"),
                )
            ).cast("binary").alias("value"),
        )
    )
    return valid_df, dlq_df


def start_bronze_and_dlq(spark: SparkSession):
    cfg = load_spark_env()
    kafka_src = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg["kafka_bootstrap"])
        .option("subscribe", cfg["input_topics"])
        .option("startingOffsets", "latest")
        .load()
    )
    valid_df, dlq_df = split_valid_and_dlq(kafka_src)

    bronze_q = (
        valid_df.writeStream.format("parquet")
        .outputMode("append")
        .option("path", cfg["bronze_path"])
        .option("checkpointLocation", f"{cfg['checkpoint_base']}/bronze_valid")
        .queryName("q_bronze_valid")
        .start()
    )

    dlq_q = (
        dlq_df.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg["kafka_bootstrap"])
        .option("topic", cfg["dlq_topic"])
        .option("checkpointLocation", f"{cfg['checkpoint_base']}/bronze_dlq")
        .queryName("q_bronze_dlq")
        .start()
    )
    return bronze_q, dlq_q

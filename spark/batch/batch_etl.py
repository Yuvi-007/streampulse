"""StreamPulse PySpark batch ETL job (inside spark/ on feat/spark)."""

import os
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


def utc_iso_ms(dt: datetime | None = None) -> str:
    now = dt.astimezone(timezone.utc) if dt else datetime.now(timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def get_batch_config() -> dict[str, Any]:
    return {
        "input_path": os.getenv("SPARK_BATCH_INPUT_PATH", "/app/data/raw"),
        "output_path": os.getenv("SPARK_BATCH_OUTPUT_PATH", "/app/spark/batch/out"),
        "shuffle_partitions": int(os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "4")),
    }


def build_batch_spark(cfg: dict[str, Any]) -> SparkSession:
    os.environ.setdefault("TZ", "UTC")
    return (
        SparkSession.builder.appName("streampulse-batch-etl")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(cfg["shuffle_partitions"]))
        .getOrCreate()
    )


def batch_event_schema() -> StructType:
    # TODO: Confirm optional/required fields against contracts/ if additional event keys exist.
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


def load_batch_events(spark: SparkSession, input_path: str) -> DataFrame:
    raw = (
        spark.read.format("json")
        .schema(batch_event_schema())
        .option("recursiveFileLookup", "true")
        .load(input_path)
    )
    return (
        raw.withColumn("event_time", F.to_timestamp(F.col("event_ts")))
        .filter(F.col("event_time").isNotNull())
        .dropDuplicates(["user_id", "session_id", "content_id", "action", "event_ts"])
    )


def compute_content_qoe_summary(df: DataFrame) -> DataFrame:
    return (
        df.groupBy(
            F.to_date(F.col("event_time")).alias("event_date_utc"),
            F.col("content_id"),
            F.col("cdn_node"),
            F.col("city"),
        )
        .agg(
            F.count("*").alias("total_events"),
            F.approx_count_distinct("user_id").alias("unique_viewers"),
            F.avg("bitrate_kbps").alias("avg_bitrate_kbps"),
            F.avg("rebuffer_ms").alias("avg_rebuffer_ms"),
            F.avg("startup_ms").alias("avg_startup_ms"),
        )
        .withColumn("batch_generated_at_utc", F.lit(utc_iso_ms()))
    )


def write_batch_outputs(summary_df: DataFrame, output_path: str) -> None:
    (
        summary_df.write.mode("overwrite")
        .partitionBy("event_date_utc")
        .parquet(f"{output_path}/content_qoe_daily")
    )


def main() -> None:
    os.environ.setdefault("TZ", "UTC")
    cfg = get_batch_config()
    spark = build_batch_spark(cfg)
    try:
        events_df = load_batch_events(spark, cfg["input_path"])
        summary_df = compute_content_qoe_summary(events_df)
        write_batch_outputs(summary_df, cfg["output_path"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

"""S-1: q_bronze_heartbeat / q_bronze_engagement.

Valid rows   -> Parquet {lake}/bronze/{heartbeat|engagement}/dt=YYYY-MM-DD/hour=HH/
Invalid rows -> Kafka `dead_letter` + Parquet {lake}/bronze/dlq/dt=YYYY-MM-DD/
"""

from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from stream_job import (
    ENGAGEMENT_FIELDS,
    HEARTBEAT_FIELDS,
    TOPIC_DLQ,
    TOPIC_ENGAGEMENT,
    TOPIC_HEARTBEAT,
    checkpoint,
    iso_ms_col,
    parse_with_errors,
    read_kafka,
)

KAFKA_WRITE_OPTS = {
    "kafka.acks": "all",
    "kafka.enable.idempotence": "true",
    "kafka.linger.ms": "20",
    "kafka.compression.type": "lz4",
    "kafka.batch.size": "65536",
}


def _write_bronze_batch(batch_df: DataFrame, batch_id: int, topic: str, cfg: dict[str, Any]) -> None:
    lake = cfg["lake_root"]
    fields = HEARTBEAT_FIELDS if topic == TOPIC_HEARTBEAT else ENGAGEMENT_FIELDS
    folder = "heartbeat" if topic == TOPIC_HEARTBEAT else "engagement"

    batch_df.persist()
    try:
        valid = (
            batch_df.filter(F.col("error_reason").isNull())
            .select(*fields, "event_ts", "kafka_partition", "kafka_offset")
            .withColumn("ingested_at", iso_ms_col(F.current_timestamp()))
            .withColumn("dt", F.date_format("event_ts", "yyyy-MM-dd"))
            .withColumn("hour", F.date_format("event_ts", "HH"))
        )
        valid.coalesce(2).write.mode("append").partitionBy("dt", "hour").parquet(f"{lake}/bronze/{folder}")

        bad = batch_df.filter(F.col("error_reason").isNotNull())
        if not bad.isEmpty():
            dlq = bad.select(
                F.lit(topic).alias("source_topic"),
                F.col("raw_payload"),
                F.col("error_reason"),
                iso_ms_col(F.current_timestamp()).alias("failed_at"),
            ).persist()
            try:
                (
                    dlq.select(F.to_json(F.struct("source_topic", "raw_payload", "error_reason", "failed_at"))
                               .alias("value"))
                    .write.format("kafka")
                    .option("kafka.bootstrap.servers", cfg["kafka_bootstrap"])
                    .option("topic", TOPIC_DLQ)
                    .options(**KAFKA_WRITE_OPTS)
                    .save()
                )
                (
                    dlq.withColumn("dt", F.substring("failed_at", 1, 10))
                    .coalesce(1).write.mode("append").partitionBy("dt").parquet(f"{lake}/bronze/dlq")
                )
                print(f"[bronze] {topic} batch {batch_id}: {dlq.count()} row(s) -> {TOPIC_DLQ}", flush=True)
            finally:
                dlq.unpersist()
    finally:
        batch_df.unpersist()


def _start_bronze(spark: SparkSession, cfg: dict[str, Any], topic: str, name: str) -> StreamingQuery:
    parsed = parse_with_errors(read_kafka(spark, cfg, topic, cfg["bronze_max_offsets"]), topic)
    return (
        parsed.writeStream.queryName(name)
        .option("checkpointLocation", checkpoint(cfg, name))
        .trigger(processingTime=cfg["bronze_trigger"])
        .foreachBatch(lambda df, bid: _write_bronze_batch(df, bid, topic, cfg))
        .start()
    )


def start_bronze_queries(spark: SparkSession, cfg: dict[str, Any]) -> list[StreamingQuery]:
    return [
        _start_bronze(spark, cfg, TOPIC_HEARTBEAT, "q_bronze_heartbeat"),
        _start_bronze(spark, cfg, TOPIC_ENGAGEMENT, "q_bronze_engagement"),
    ]

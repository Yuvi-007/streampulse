"""StreamPulse PySpark streaming scaffold (0:00+ build inside spark/)."""

import os
from pyspark.sql import SparkSession


def build_spark_session() -> SparkSession:
    os.environ.setdefault("TZ", "UTC")
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092")
    redis_host = os.getenv("REDIS_HOST", "redis")
    redis_port = os.getenv("REDIS_PORT", "6379")
    spark = (
        SparkSession.builder.appName("streampulse-streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )
    spark.conf.set("streampulse.kafka.bootstrap", bootstrap)
    spark.conf.set("streampulse.redis.host", redis_host)
    spark.conf.set("streampulse.redis.port", redis_port)
    return spark


def start_qoe_cdn_city_query(spark: SparkSession, checkpoint_dir: str):
    # TODO: Read Kafka stream, compute window + cdn_node + city QoE metrics (UTC ISO-8601 ms),
    # publish ch:qoe and update alerts:active keyed by {scope}:{target} (e.g., cdn_node:PUN-01, city:Pune),
    # and publish ch:alerts with isolated checkpoint_dir.
    raise NotImplementedError("Implement q_qoe_cdn_city in spark/streaming/stream_job.py")


def start_viewers_content_query(spark: SparkSession, checkpoint_dir: str):
    # TODO: Read Kafka stream, compute window + content_id active viewers (UTC ISO-8601 ms),
    # write snap:viewers:content, and maintain recent:{user_id} = content_id|action with isolated checkpoint_dir.
    raise NotImplementedError("Implement start_viewers_content_query in spark/streaming/stream_job.py")


def main() -> None:
    os.environ.setdefault("TZ", "UTC")
    ckpt_root = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints")
    spark = build_spark_session()
    try:
        start_qoe_cdn_city_query(spark, f"{ckpt_root}/q_qoe_cdn_city")
        start_viewers_content_query(spark, f"{ckpt_root}/q_viewers_content")
        spark.streams.awaitAnyTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

import os
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import SparkSession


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

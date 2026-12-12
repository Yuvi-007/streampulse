"""spark-stream entrypoint (compose: python3 /app/spark/streaming/main.py).

Starts every streaming query with its own checkpoint under {SPARK_CHECKPOINT_ROOT}/{query}:
  q_bronze_heartbeat, q_bronze_engagement   -> Bronze Parquet + dead_letter      (S-1)
  q_qoe_cdn_city, q_viewers_content         -> snap:* + ch:qoe (+ alerts)        (S-2, S-3)
  q_engagement_recent                       -> recent:{user_id}                  (S-3)
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from alerts_recent import AlertEngine, start_engagement_recent  # noqa: E402
from bronze_dlq import start_bronze_queries  # noqa: E402
from metrics import StreamMetrics, StreamMetricsListener  # noqa: E402
from qoe_viewers_redis import start_qoe_cdn_city, start_viewers_content  # noqa: E402
from stream_job import build_spark_session, get_config, get_producer, utc_iso_ms  # noqa: E402


def main() -> None:
    cfg = get_config()
    print(f"[spark-stream] {utc_iso_ms()} starting: master={cfg['master']} driver={cfg['driver_memory']} "
          f"kafka={cfg['kafka_bootstrap']} redis={cfg['redis_host']}:{cfg['redis_port']} "
          f"lake={cfg['lake_root']} checkpoints={cfg['checkpoint_root']}", flush=True)

    spark = build_spark_session(cfg, "streampulse-stream")
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    spark.streams.addListener(StreamMetricsListener(cfg))

    metrics = StreamMetrics(cfg)
    alerts = AlertEngine(cfg)
    queries = [
        start_qoe_cdn_city(spark, cfg, alerts, metrics),
        start_viewers_content(spark, cfg),
        start_engagement_recent(spark, cfg),
        *start_bronze_queries(spark, cfg),
    ]
    print(f"[spark-stream] running: {', '.join(q.name for q in queries)}", flush=True)
    try:
        spark.streams.awaitAnyTermination()
    finally:
        for q in spark.streams.active:
            q.stop()
        get_producer(cfg).flush(5)
        spark.stop()


if __name__ == "__main__":
    main()

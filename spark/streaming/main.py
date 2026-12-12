import glob
import os
import sys
from pathlib import Path

spark_pkg_dir = str(Path(__file__).resolve().parents[1])
if spark_pkg_dir not in sys.path:
    sys.path.insert(0, spark_pkg_dir)

for spark_root in [os.getenv("SPARK_HOME", "/opt/spark"), "/opt/spark", "/usr/local/spark"]:
    py_dir = os.path.join(spark_root, "python")
    if os.path.isdir(py_dir):
        if py_dir not in sys.path:
            sys.path.insert(0, py_dir)
        for zip_path in sorted(glob.glob(os.path.join(py_dir, "lib", "py4j-*-src.zip"))):
            if zip_path not in sys.path:
                sys.path.insert(0, zip_path)
        break

from pyspark.sql import SparkSession
from streaming.alerts_recent import start_alerts_and_recent_queries
from streaming.bronze_dlq import load_spark_env, split_valid_and_dlq
from streaming.qoe_viewers_redis import start_qoe_and_viewers_queries


def main():
    cfg = load_spark_env()
    ivy_dir = os.getenv("SPARK_JARS_IVY", "/tmp/.ivy2")
    kafka_pkg = os.getenv(
        "SPARK_KAFKA_PACKAGE",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7",
    )
    builder = (
        SparkSession.builder.appName("StreamPulseStreaming")
        .master(os.getenv("SPARK_MASTER", "local[6]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.ivy", ivy_dir)
    )
    if kafka_pkg:
        builder = builder.config("spark.jars.packages", kafka_pkg)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))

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
        .start()
    )
    start_qoe_and_viewers_queries(valid_df, cfg["checkpoint_base"])
    start_alerts_and_recent_queries(valid_df, cfg["checkpoint_base"])
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()

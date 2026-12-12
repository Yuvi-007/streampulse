import os
from pyspark.sql import SparkSession
from streaming.alerts_recent import start_alerts_and_recent_queries
from streaming.bronze_dlq import load_spark_env, split_valid_and_dlq
from streaming.qoe_viewers_redis import start_qoe_and_viewers_queries


def main():
    cfg = load_spark_env()
    spark = (
        SparkSession.builder.appName("StreamPulseStreaming")
        .master(os.getenv("SPARK_MASTER", "local[6]"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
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

    start_qoe_and_viewers_queries(valid_df, cfg["checkpoint_base"])
    start_alerts_and_recent_queries(valid_df, cfg["checkpoint_base"])
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()

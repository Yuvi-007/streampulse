import os
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def run_six_dq_checks(df: DataFrame) -> dict:
    total_rows = df.count()
    null_event_id = df.filter(F.col("event_id").isNull()).count()
    null_ts = df.filter(F.col("event_ts").isNull()).count()
    dup_event_id = total_rows - df.filter(F.col("event_id").isNotNull()).dropDuplicates(["event_id"]).count()
    bad_rebuffer = df.filter((F.col("rebuffer_ratio") < 0.0) | (F.col("rebuffer_ratio") > 1.0)).count()
    neg_watch = df.filter(F.col("watch_ms") < 0).count()
    neg_bitrate = df.filter(F.col("bitrate_kbps") < 0).count()

    return {
        "total_rows": total_rows,
        "dq1_null_event_id": null_event_id,
        "dq2_null_event_ts": null_ts,
        "dq3_duplicate_event_id": dup_event_id,
        "dq4_out_of_range_rebuffer": bad_rebuffer,
        "dq5_negative_watch_ms": neg_watch,
        "dq6_negative_bitrate_kbps": neg_bitrate,
    }


def _path_exists(spark: SparkSession, path: str) -> bool:
    if os.path.exists(path):
        return True
    jvm_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = jvm_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return bool(fs.exists(jvm_path))


def run_batch_etl(spark: SparkSession):
    bronze_path = os.getenv("SPARK_BRONZE_PATH", "/data/bronze")
    silver_path = os.getenv("SPARK_SILVER_PATH", "/data/silver")
    gold_watch_path = os.getenv("SPARK_GOLD_WATCH_PATH", "/data/gold/watch_time")
    gold_cdn_path = os.getenv("SPARK_GOLD_CDN_PATH", "/data/gold/cdn_quality")

    spark.conf.set("spark.sql.parquet.compression.codec", "snappy")

    if not _path_exists(spark, bronze_path):
        print(f"BATCH_SKIPPED_MISSING_BRONZE: path={bronze_path}")
        return

    bronze_df = spark.read.parquet(bronze_path)
    dq_report = run_six_dq_checks(bronze_df)
    print("DQ_CHECK_SUMMARY:", {k: v for k, v in dq_report.items()})

    silver_df = (
        bronze_df.filter(F.col("event_id").isNotNull() & F.col("event_ts").isNotNull())
        .filter((F.col("rebuffer_ratio") >= 0.0) & (F.col("rebuffer_ratio") <= 1.0))
        .filter((F.col("watch_ms") >= 0) & (F.col("bitrate_kbps") >= 0))
        .dropDuplicates(["event_id"])
        .withColumn("event_date_utc", F.date_format(F.col("event_ts"), "yyyy-MM-dd"))
        .withColumn("event_ts_utc_ms", F.date_format(F.col("event_ts"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"))
    )

    silver_df.write.mode("overwrite").partitionBy("event_date_utc").parquet(silver_path)

    gold_watch_df = (
        silver_df.groupBy("event_date_utc", "content_id")
        .agg(
            F.sum("watch_ms").alias("total_watch_ms"),
            F.approx_count_distinct("user_id").alias("unique_viewers"),
            F.count("*").alias("event_count"),
        )
    )
    gold_watch_df.write.mode("overwrite").partitionBy("event_date_utc").parquet(gold_watch_path)

    gold_cdn_df = (
        silver_df.groupBy("event_date_utc", "cdn_node", "city")
        .agg(
            F.avg("rebuffer_ratio").alias("avg_rebuffer_ratio"),
            F.avg("bitrate_kbps").alias("avg_bitrate_kbps"),
            F.count("*").alias("event_count"),
        )
    )
    gold_cdn_df.write.mode("overwrite").partitionBy("event_date_utc").parquet(gold_cdn_path)

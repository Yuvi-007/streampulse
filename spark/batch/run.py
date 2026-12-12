import os
from datetime import timezone
from pyspark.sql import SparkSession
from batch.etl_pipeline import run_batch_etl


def main() -> None:
    os.environ.setdefault("TZ", "UTC")
    spark = (
        SparkSession.builder.appName("streampulse-batch-etl")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    try:
        run_batch_etl(
            spark=spark,
            input_path=os.getenv("BATCH_INPUT_PATH", "/data/bronze"),
            output_path=os.getenv("BATCH_OUTPUT_PATH", "/data/gold"),
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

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

"""S-0 Spark UI check helper (no streaming queries)."""

import os
import time
from pyspark.sql import SparkSession


def main() -> None:
    os.environ.setdefault("TZ", "UTC")
    # TODO (at 0:00+): Implement streaming/batch logic and recent:{user_id} = content_id|action.
    spark = (
        SparkSession.builder.appName("streampulse-s0-ui-check")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    time.sleep(25)
    spark.stop()


if __name__ == "__main__":
    main()

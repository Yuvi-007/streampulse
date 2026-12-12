"""S-4: daily Bronze -> Silver -> Gold ETL for one UTC date.

Inputs  {lake}/bronze/heartbeat/dt=D/hour=HH/      live heartbeats written by q_bronze_heartbeat
        {history}/session_logs/*.parquet            simulator HISTORY run (same heartbeat contract)
        {history}/viewing_history/                  30-day viewing history (optional, from ml/)
        {reference}/catalogue.parquet               title / language (optional, from ml/)
Outputs {lake}/silver/heartbeat_clean/dt=D/         dedup on (session_id, timestamp), valid ranges
        {lake}/gold/watch_time/dt=D/
        {lake}/gold/cdn_quality/dt=D/
        {lake}/gold/_dq_report/dt=D/report.json
Each heartbeat = 10 s of watch time. Re-running a date overwrites only that dt partition.
"""

import glob
import json
import os
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from etl_pipeline import BITRATE_LADDER, REQUIRED_FIELDS, build_checks, silver_checks

HEARTBEAT_COLS = ["session_id", "user_id", "content_id", "cdn_node", "city", "device",
                  "bitrate_kbps", "buffering_ms", "dropped_frames", "event", "timestamp"]
HEARTBEAT_S = 10.0
ALERT_RATIO = 0.02
ALERT_MIN_HEARTBEATS = 200


def utc_iso_ms(dt: datetime | None = None) -> str:
    dt = (dt or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def get_batch_config() -> dict[str, Any]:
    return {
        "master": os.getenv("SPARK_BATCH_MASTER", "local[4]"),
        "driver_memory": os.getenv("SPARK_DRIVER_MEMORY", "2g"),
        "lake_root": os.getenv("SPARK_LAKE_ROOT", "/data/lake").rstrip("/"),
        "history_root": os.getenv("SPARK_HISTORY_ROOT", "/data/history").rstrip("/"),
        "reference_root": os.getenv("SPARK_REFERENCE_ROOT", "/data/reference").rstrip("/"),
        "redis_host": os.getenv("REDIS_HOST", "redis"),
        "redis_port": int(os.getenv("REDIS_PORT", "6379")),
        "ui_port": os.getenv("SPARK_UI_PORT", "4041"),
    }


def build_batch_spark(cfg: dict[str, Any]) -> SparkSession:
    return (
        SparkSession.builder.appName("streampulse-batch")
        .master(cfg["master"])
        .config("spark.driver.memory", cfg["driver_memory"])
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.port", cfg["ui_port"])
        .getOrCreate()
    )


def parse_ts(col: Column) -> Column:
    return F.coalesce(F.to_timestamp(col, "yyyy-MM-dd'T'HH:mm:ss.SSSX"), F.to_timestamp(col))


def _has_parquet(path: str) -> bool:
    if os.path.isfile(path):
        return path.endswith(".parquet")
    return bool(glob.glob(os.path.join(path, "**", "*.parquet"), recursive=True))


# ---------------------------------------------------------------- inputs
def load_heartbeats(spark: SparkSession, cfg: dict[str, Any], dt: str) -> tuple[DataFrame | None, dict[str, int]]:
    frames, counts = [], {"bronze_rows": 0, "history_rows": 0}

    bronze_root = f"{cfg['lake_root']}/bronze/heartbeat"
    bronze_dt = f"{bronze_root}/dt={dt}"
    if _has_parquet(bronze_dt):
        bronze = (
            spark.read.option("basePath", bronze_root).parquet(bronze_dt)
            .select(*HEARTBEAT_COLS).withColumn("source", F.lit("live"))
        )
        counts["bronze_rows"] = bronze.count()
        frames.append(bronze)

    history_dir = f"{cfg['history_root']}/session_logs"
    if _has_parquet(history_dir):
        history = (
            spark.read.parquet(f"{history_dir}/*.parquet")
            .select(*HEARTBEAT_COLS)
            .filter(F.date_format(parse_ts(F.col("timestamp")), "yyyy-MM-dd") == dt)
            .withColumn("source", F.lit("history"))
        )
        counts["history_rows"] = history.count()
        frames.append(history)

    if not frames:
        return None, counts
    df = frames[0]
    for other in frames[1:]:
        df = df.unionByName(other)
    df = (
        df.withColumn("bitrate_kbps", F.col("bitrate_kbps").cast("int"))
        .withColumn("buffering_ms", F.col("buffering_ms").cast("int"))
        .withColumn("dropped_frames", F.col("dropped_frames").cast("int"))
        .withColumn("event_ts", parse_ts(F.col("timestamp")))
    )
    return df, counts


def load_viewing_history(spark: SparkSession, cfg: dict[str, Any], dt: str) -> DataFrame | None:
    path = f"{cfg['history_root']}/viewing_history"
    if not _has_parquet(path):
        return None
    vh = spark.read.option("recursiveFileLookup", "true").parquet(path)
    started = F.coalesce(parse_ts(F.col("started_at").cast("string")), F.col("started_at").cast("timestamp"))
    return (
        vh.withColumn("started_ts", started)
        .filter(F.date_format("started_ts", "yyyy-MM-dd") == dt)
        .filter(F.col("content_id").isNotNull() & F.col("user_id").isNotNull())
        .select(
            "content_id",
            F.coalesce(F.col("city"), F.lit("unknown")).alias("city"),
            F.concat_ws("|", "user_id", F.col("started_ts").cast("string")).alias("session_key"),
            "user_id",
            F.col("watch_minutes").cast("double").alias("watch_minutes"),
        )
    )


def load_catalogue(spark: SparkSession, cfg: dict[str, Any]) -> DataFrame | None:
    path = f"{cfg['reference_root']}/catalogue.parquet"
    if not _has_parquet(path):
        return None
    cat = spark.read.parquet(path)
    cols = set(cat.columns)
    return cat.select(
        "content_id",
        (F.col("title") if "title" in cols else F.lit(None).cast("string")).alias("cat_title"),
        (F.col("language") if "language" in cols else F.lit(None).cast("string")).alias("cat_language"),
    ).dropDuplicates(["content_id"])


# ---------------------------------------------------------------- silver / gold
def build_silver(raw: DataFrame, dt: str) -> tuple[DataFrame, dict[str, int]]:
    null_any = F.lit(False)
    for f in REQUIRED_FIELDS:
        null_any = null_any | F.col(f).isNull()
    tagged = raw.withColumn(
        "reject_reason",
        F.when(null_any, "MISSING_FIELD")
        .when(~F.col("bitrate_kbps").isin(BITRATE_LADDER) | ~F.col("buffering_ms").between(0, 10_000)
              | (F.col("dropped_frames") < 0), "OUT_OF_RANGE")
        .when(F.date_format("event_ts", "yyyy-MM-dd") != F.lit(dt), "OUTSIDE_DT"),
    )
    rejected = {r["reject_reason"]: int(r["count"]) for r in
                tagged.filter(F.col("reject_reason").isNotNull()).groupBy("reject_reason").count().collect()}
    valid = tagged.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    silver = valid.dropDuplicates(["session_id", "timestamp"]).withColumn("dt", F.lit(dt))
    return silver, rejected


def build_watch_time(silver: DataFrame | None, vh: DataFrame | None, catalogue: DataFrame | None) -> DataFrame:
    parts = []
    if silver is not None:
        parts.append(silver.filter(F.col("event") != "stop").select(
            "content_id", "city", F.col("session_id").alias("session_key"), "user_id",
            F.lit(HEARTBEAT_S / 60.0).alias("watch_minutes"),
        ))
    if vh is not None:
        parts.append(vh)
    unified = parts[0]
    for p in parts[1:]:
        unified = unified.unionByName(p)
    agg = unified.groupBy("content_id", "city").agg(
        F.round(F.sum("watch_minutes"), 3).cast("double").alias("watch_minutes"),
        F.countDistinct("session_key").cast("long").alias("sessions"),
        F.countDistinct("user_id").cast("long").alias("unique_viewers"),
    )
    if catalogue is not None:
        agg = agg.join(F.broadcast(catalogue), "content_id", "left")
    else:
        agg = (agg.withColumn("cat_title", F.lit(None).cast("string"))
               .withColumn("cat_language", F.lit(None).cast("string")))
    return agg.select(
        "content_id",
        F.coalesce("cat_title", "content_id").alias("title"),
        F.coalesce("cat_language", F.lit("unknown")).alias("language"),
        "city", "watch_minutes", "sessions", "unique_viewers",
    )


def build_cdn_quality(silver: DataFrame) -> DataFrame:
    per_minute = (
        silver.groupBy("cdn_node", "city", F.date_trunc("minute", "event_ts").alias("minute"))
        .agg(F.count(F.lit(1)).alias("hb"), F.sum("buffering_ms").alias("buf"))
        .withColumn("breach", (F.col("buf") / (F.col("hb") * HEARTBEAT_S * 1000) > ALERT_RATIO)
                    & (F.col("hb") >= ALERT_MIN_HEARTBEATS))
        .groupBy("cdn_node", "city")
        .agg(F.sum(F.col("breach").cast("int")).cast("int").alias("alert_minutes"))
    )
    n = F.count(F.lit(1))
    daily = silver.groupBy("cdn_node", "city").agg(
        n.cast("long").alias("heartbeats"),
        (F.sum("buffering_ms") / (n * HEARTBEAT_S * 1000)).cast("double").alias("rebuffer_ratio"),
        F.avg("bitrate_kbps").cast("double").alias("avg_bitrate_kbps"),
        F.percentile_approx("buffering_ms", 0.95, 10000).cast("double").alias("p95_buffering_ms"),
        (F.sum("dropped_frames") / (n * HEARTBEAT_S / 60.0)).cast("double").alias("dropped_frames_per_min"),
    )
    return daily.join(per_minute, ["cdn_node", "city"], "left").select(
        "cdn_node", "city", "heartbeats",
        F.round("rebuffer_ratio", 6).alias("rebuffer_ratio"),
        F.round("avg_bitrate_kbps", 2).alias("avg_bitrate_kbps"),
        "p95_buffering_ms",
        F.round("dropped_frames_per_min", 4).alias("dropped_frames_per_min"),
        F.coalesce("alert_minutes", F.lit(0)).cast("int").alias("alert_minutes"),
    )


def _write_partition(df: DataFrame, path: str, dt: str) -> None:
    # partitionOverwriteMode=dynamic: only dt=<dt> is replaced, other days stay.
    df.withColumn("dt", F.lit(dt)).coalesce(1).write.mode("overwrite").partitionBy("dt").parquet(path)


# ---------------------------------------------------------------- one date
def run_date(spark: SparkSession, cfg: dict[str, Any], dt: str, skip_empty: bool = False) -> dict[str, Any] | None:
    started = datetime.now(timezone.utc)
    lake = cfg["lake_root"]
    raw, counts = load_heartbeats(spark, cfg, dt)
    vh = load_viewing_history(spark, cfg, dt)
    vh_rows = vh.count() if vh is not None else 0
    if vh_rows == 0:
        vh = None
    input_rows = counts["bronze_rows"] + counts["history_rows"] + vh_rows
    if input_rows == 0 and skip_empty:
        print(f"[batch] {dt}: no input, skipped", flush=True)
        return None

    silver_stats = {"rows": 0, "null_rows": 0, "bad_bitrate": 0, "bad_buffering": 0, "outside_dt": 0,
                    "distinct_keys": 0}
    rejected: dict[str, int] = {}
    duplicates_removed = watch_rows = cdn_rows = 0
    silver = None

    if raw is not None and counts["bronze_rows"] + counts["history_rows"] > 0:
        silver_df, rejected = build_silver(raw, dt)
        silver_df.write.mode("overwrite").partitionBy("dt").parquet(f"{lake}/silver/heartbeat_clean")
        silver = spark.read.parquet(f"{lake}/silver/heartbeat_clean/dt={dt}")  # check what was written
        silver_stats = silver_checks(silver, dt)
        valid_rows = counts["bronze_rows"] + counts["history_rows"] - sum(rejected.values())
        duplicates_removed = valid_rows - silver_stats["rows"]

    if silver is not None or vh is not None:
        _write_partition(build_watch_time(silver, vh, load_catalogue(spark, cfg)), f"{lake}/gold/watch_time", dt)
        watch_rows = spark.read.parquet(f"{lake}/gold/watch_time/dt={dt}").count()
    if silver is not None and silver_stats["rows"] > 0:
        _write_partition(build_cdn_quality(silver), f"{lake}/gold/cdn_quality", dt)
        cdn_rows = spark.read.parquet(f"{lake}/gold/cdn_quality/dt={dt}").count()

    checks = build_checks(dt, input_rows, silver_stats, duplicates_removed, watch_rows, cdn_rows)
    passed = sum(c["passed"] for c in checks)
    report = {
        "dt": dt,
        "generated_at": utc_iso_ms(),
        "duration_s": round((datetime.now(timezone.utc) - started).total_seconds(), 2),
        "inputs": {**counts, "viewing_history_rows": vh_rows},
        "silver": {"rows": silver_stats["rows"], "rejected_by_reason": rejected,
                   "duplicates_removed": duplicates_removed},
        "gold": {"watch_time_rows": watch_rows, "cdn_quality_rows": cdn_rows},
        "checks": checks,
        "dq_checks_passed": passed,
        "dq_checks_total": len(checks),
        "status": "PASS" if passed == len(checks) else "FAIL",
    }
    report_dir = f"{lake}/gold/_dq_report/dt={dt}"
    os.makedirs(report_dir, exist_ok=True)
    with open(f"{report_dir}/report.json", "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
    print(f"[batch] {dt}: {report['status']} {passed}/{len(checks)} checks | inputs={report['inputs']} "
          f"silver={silver_stats['rows']} dupes_removed={duplicates_removed} rejected={rejected} "
          f"gold watch_time={watch_rows} cdn_quality={cdn_rows}", flush=True)
    for c in checks:
        if not c["passed"]:
            print(f"[batch] {dt}:   FAILED {c['name']} value={c['value']} expected {c['expected']}", flush=True)
    return report

"""Data-quality checks for the daily batch (PROJECT_RULES section 8.3).

Every check is reported in gold/_dq_report/dt=YYYY-MM-DD/report.json:
  row count > 0; zero nulls in required fields (silver); bitrate in ladder;
  buffering_ms in 0-10000; duplicates removed (count logged); event timestamps inside dt;
  Gold row counts > 0.
"""

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

BITRATE_LADDER = [400, 800, 1500, 3000, 6000]
REQUIRED_FIELDS = ["session_id", "user_id", "content_id", "cdn_node", "city", "device",
                   "bitrate_kbps", "buffering_ms", "dropped_frames", "event", "timestamp", "event_ts"]


def _check(name: str, passed: bool, value: Any, expected: str) -> dict[str, Any]:
    return {"name": name, "passed": bool(passed), "value": value, "expected": expected}


def silver_checks(silver: DataFrame, dt: str) -> dict[str, int]:
    """One pass over Silver for every per-row rule."""
    null_any = F.lit(False)
    for f in REQUIRED_FIELDS:
        null_any = null_any | F.col(f).isNull()
    row = silver.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(null_any, 1).otherwise(0)).alias("null_rows"),
        F.sum(F.when(~F.col("bitrate_kbps").isin(BITRATE_LADDER), 1).otherwise(0)).alias("bad_bitrate"),
        F.sum(F.when(~F.col("buffering_ms").between(0, 10_000), 1).otherwise(0)).alias("bad_buffering"),
        F.sum(F.when(F.date_format("event_ts", "yyyy-MM-dd") != F.lit(dt), 1).otherwise(0)).alias("outside_dt"),
        F.countDistinct("session_id", "timestamp").alias("distinct_keys"),
    ).first()
    return {k: int(row[k] or 0) for k in row.asDict()}


def build_checks(dt: str, input_rows: int, silver: dict[str, int], duplicates_removed: int,
                 watch_rows: int, cdn_rows: int) -> list[dict[str, Any]]:
    has_heartbeats = silver["rows"] > 0
    return [
        _check("input_row_count", input_rows > 0, input_rows, "> 0"),
        _check("silver_required_nulls", silver["null_rows"] == 0, silver["null_rows"], "== 0"),
        _check("silver_bitrate_in_ladder", silver["bad_bitrate"] == 0, silver["bad_bitrate"],
               f"0 rows outside {BITRATE_LADDER}"),
        _check("silver_buffering_ms_in_range", silver["bad_buffering"] == 0, silver["bad_buffering"],
               "0 rows outside 0-10000"),
        _check("silver_duplicates_removed", silver["distinct_keys"] == silver["rows"],
               {"removed": duplicates_removed, "remaining": silver["rows"] - silver["distinct_keys"]},
               "0 duplicate (session_id, timestamp) left"),
        _check("silver_event_ts_inside_dt", silver["outside_dt"] == 0, silver["outside_dt"], f"all rows on {dt}"),
        _check("gold_watch_time_rows", watch_rows > 0, watch_rows, "> 0"),
        _check("gold_cdn_quality_rows", cdn_rows > 0 or not has_heartbeats, cdn_rows,
               "> 0 (n/a when the day has no heartbeats)"),
    ]

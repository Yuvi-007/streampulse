"""Batch ETL entrypoint (S-4).

  docker compose -f infra/docker-compose.yml --profile batch run --rm batch            # today (UTC)
  ... run --rm batch python3 /app/spark/batch/run.py --date 2026-12-12
  ... run --rm batch python3 /app/spark/batch/run.py --backfill 30
  (inside /app also: python3 -m spark.batch.run --date YYYY-MM-DD)

Writes metrics:batch -> gold_rows, dq_checks_passed, dq_checks_total. Exit code 1 if any DQ check fails.
"""

import argparse
import os
import sys
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from batch_etl import build_batch_spark, get_batch_config, run_date, utc_iso_ms  # noqa: E402


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="StreamPulse daily Bronze -> Silver -> Gold batch")
    g = p.add_mutually_exclusive_group()
    g.add_argument("--date", help="UTC date YYYY-MM-DD (default: today UTC)")
    g.add_argument("--backfill", type=int, metavar="N", help="process the last N days up to today, skipping empty days")
    return p.parse_args()


def publish_metrics(cfg: dict, reports: list[dict]) -> None:
    try:
        import redis

        r = redis.Redis(host=cfg["redis_host"], port=cfg["redis_port"], decode_responses=True,
                        socket_timeout=5, socket_connect_timeout=5)
        latest = max(reports, key=lambda x: x["dt"])
        r.hset("metrics:batch", mapping={
            "gold_rows": sum(x["gold"]["watch_time_rows"] + x["gold"]["cdn_quality_rows"] for x in reports),
            "dq_checks_passed": sum(x["dq_checks_passed"] for x in reports),
            "dq_checks_total": sum(x["dq_checks_total"] for x in reports),
            "dates": ",".join(sorted(x["dt"] for x in reports)),
            "latest_dt": latest["dt"],
            "status": "PASS" if all(x["status"] == "PASS" for x in reports) else "FAIL",
            "updated_at": utc_iso_ms(),
        })
        print("[batch] metrics:batch updated", flush=True)
    except Exception as exc:  # the lake is the source of truth; Redis is best effort here
        print(f"[batch] WARN could not write metrics:batch: {exc!r}", flush=True)


def main() -> int:
    args = parse_args()
    cfg = get_batch_config()
    today = datetime.now(timezone.utc).date()
    if args.backfill:
        dates = [today - timedelta(days=i) for i in range(args.backfill - 1, -1, -1)]
    else:
        dates = [date.fromisoformat(args.date) if args.date else today]

    print(f"[batch] {utc_iso_ms()} dates={dates[0]}..{dates[-1]} lake={cfg['lake_root']} "
          f"history={cfg['history_root']}", flush=True)
    spark = build_batch_spark(cfg)
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    try:
        reports = [rep for d in dates
                   if (rep := run_date(spark, cfg, d.isoformat(), skip_empty=bool(args.backfill))) is not None]
    finally:
        spark.stop()

    if not reports:
        print("[batch] nothing processed", flush=True)
        return 1
    publish_metrics(cfg, reports)
    ok = all(r["status"] == "PASS" for r in reports)
    print(f"[batch] done: {len(reports)} date(s), status={'PASS' if ok else 'FAIL'}", flush=True)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

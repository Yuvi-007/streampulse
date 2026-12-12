"""Gold Parquet reader (DuckDB) for GET /api/insights/gold. The lake is mounted read-only."""

import datetime as _dt
import decimal
import json
import math
import re

import duckdb

from config import LAKE_DIR

GOLD_DIR = LAKE_DIR / "gold"
DT_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
# Table -> default ordering (whitelisted, never user-supplied SQL).
TABLES = {
    "watch_time": "watch_minutes DESC NULLS LAST",
    "cdn_quality": "rebuffer_ratio DESC NULLS LAST",
}


class GoldError(ValueError):
    pass


def available_dts(table: str) -> list[str]:
    root = GOLD_DIR / table
    if not root.is_dir():
        return []
    dts = []
    for p in root.iterdir():
        if p.is_dir() and p.name.startswith("dt=") and DT_RE.match(p.name[3:]) and any(p.glob("*.parquet")):
            dts.append(p.name[3:])
    return sorted(dts, reverse=True)


def _json_safe(v):
    if isinstance(v, float):
        return None if math.isnan(v) or math.isinf(v) else round(v, 6)
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, _dt.datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=_dt.timezone.utc)
        return v.astimezone(_dt.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    if isinstance(v, _dt.date):
        return v.isoformat()
    return v


def _dq_summary(dt: str) -> dict | None:
    path = GOLD_DIR / "_dq_report" / f"dt={dt}" / "report.json"
    try:
        report = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    checks = report.get("checks") or []
    return {
        "passed": sum(1 for c in checks if c.get("passed")),
        "total": len(checks),
        "generated_at": report.get("generated_at"),
        "checks": [{"name": c.get("name"), "passed": c.get("passed"), "value": c.get("value"),
                    "expected": c.get("expected")} for c in checks],
    }


def read_gold(table: str, dt: str | None, limit: int) -> dict:
    if table not in TABLES:
        raise GoldError(f"unknown table {table!r}; expected one of {sorted(TABLES)}")
    dts = available_dts(table)
    if dt in (None, "", "latest"):
        if not dts:
            raise FileNotFoundError(f"no Gold partitions found for {table}")
        dt = dts[0]
    elif not DT_RE.match(dt):
        raise GoldError("dt must be YYYY-MM-DD or 'latest'")
    elif dt not in dts:
        raise FileNotFoundError(f"no Gold partition dt={dt} for {table}")

    # table and dt are both validated above, so the path is safe to inline.
    glob = (GOLD_DIR / table / f"dt={dt}" / "*.parquet").as_posix()
    con = duckdb.connect(database=":memory:")
    try:
        source = f"read_parquet('{glob}')"
        total = con.execute(f"SELECT count(*) FROM {source}").fetchone()[0]
        cur = con.execute(f"SELECT * FROM {source} ORDER BY {TABLES[table]} LIMIT ?", [limit])
        columns = [d[0] for d in cur.description]
        raw_rows = cur.fetchall()
    finally:
        con.close()

    rows = []
    for r in raw_rows:
        row = {c: _json_safe(v) for c, v in zip(columns, r)}
        row.setdefault("dt", dt)  # Spark partitionBy(dt) keeps dt in the path, not the file
        rows.append(row)
    if "dt" not in columns:
        columns = ["dt", *columns]
    return {
        "table": table,
        "dt": dt,
        "available_dts": dts,
        "total_rows": int(total),
        "limit": limit,
        "columns": columns,
        "rows": rows,
        "dq": _dq_summary(dt),
    }

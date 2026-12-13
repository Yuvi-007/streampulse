"""A-1: load reference data into the Redis hot store.

  catalog:{content_id}       hash   title, genre, language, cast   (contracts/schemas.md section 2)
  rec:popular:{language}     string JSON top 50 [{content_id, score}] by 30-day watch minutes (cold start)

Builds the reference Parquet first when it is missing.
Run:  python -m reference.load_redis      (inside the ml-scorer image, cwd /app)
"""

from __future__ import annotations

import json
import logging
import sys
import time
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common import CATALOGUE_PATH, VIEWING_HISTORY_DIR, redis_client, utc_now_iso  # noqa: E402
from reference.build_reference import build, reference_exists  # noqa: E402

log = logging.getLogger("ml.reference.load_redis")
POPULAR_TOP_N = 50
CHUNK = 1000


def popular_by_language(catalogue: pd.DataFrame, history: pd.DataFrame) -> dict[str, list[dict]]:
    titles = catalogue[catalogue["kind"] == "title"][["content_id", "language"]]
    agg = (history.groupby("content_id", as_index=False)["watch_minutes"].sum()
           .merge(titles, on="content_id", how="inner"))
    out: dict[str, list[dict]] = {}
    for lang, grp in agg.groupby("language"):
        top = grp.nlargest(POPULAR_TOP_N, "watch_minutes")
        peak = float(top["watch_minutes"].max()) or 1.0
        out[str(lang)] = [{"content_id": cid, "score": round(float(m) / peak, 4)}
                          for cid, m in zip(top["content_id"], top["watch_minutes"])]
    return out


def load() -> dict:
    if not reference_exists():
        log.info("reference data missing; building it first")
        build()
    t0 = time.time()
    catalogue = pd.read_parquet(CATALOGUE_PATH)
    history = pd.read_parquet(VIEWING_HISTORY_DIR, columns=["content_id", "watch_minutes"])
    r = redis_client()

    rows = catalogue[["content_id", "title", "genre", "language", "cast"]].astype(str).to_dict("records")
    for i in range(0, len(rows), CHUNK):
        pipe = r.pipeline(transaction=False)
        for row in rows[i:i + CHUNK]:
            cid = row.pop("content_id")
            pipe.hset(f"catalog:{cid}", mapping=row)
        pipe.execute()

    popular = popular_by_language(catalogue, history)
    pipe = r.pipeline(transaction=False)
    for lang, items in popular.items():
        pipe.set(f"rec:popular:{lang}", json.dumps(items, separators=(",", ":")))
    pipe.execute()

    summary = {
        "catalog_keys": len(rows),
        "popular_languages": sorted(popular),
        "popular_items_per_language": {k: len(v) for k, v in popular.items()},
        "loaded_at": utc_now_iso(),
        "seconds": round(time.time() - t0, 2),
    }
    log.info("redis load done: %s", summary)
    return summary


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    print(json.dumps(load(), indent=2))


if __name__ == "__main__":
    main()

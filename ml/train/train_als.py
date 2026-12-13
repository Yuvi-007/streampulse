"""A-2: fast ALS precompute (v1.1 override #8) -> Redis rec:{user_id}.

Spark MLlib ALS, implicit feedback, rank=16, maxIter=8 (regParam=0.1, alpha=10),
confidence = log1p(summed watch_minutes) per (user, title) from the 30-day viewing history
(log scaling keeps alpha x confidence in a sane range; raw minutes over-weight long titles).
Top 50 unseen titles are written as JSON [{content_id, score}] to rec:{user_id} for the most
active 5,000-10,000 users (ALWAYS including the pinned demo viewer U-00001). Every other user
falls back to rec:popular:{language} (written by reference/load_redis.py).

Outputs: Redis rec:{user_id}; Spark model /data/models/als-implicit-v1/ + als-implicit-v1.json.
Optional --eval: precision@10 on a last-3-days holdout vs a popularity baseline.

Run (Spark image with numpy, see train/Dockerfile.als):
  python3 train/train_als.py [--eval]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common import (ALS_MODEL_VERSION, DEMO_USER_ID, MATCH_CONTENT_ID, MODELS_DIR,  # noqa: E402
                    VIEWING_HISTORY_DIR, redis_client, utc_now_iso)

from pyspark.ml.feature import StringIndexer  # noqa: E402
from pyspark.ml.recommendation import ALS  # noqa: E402
from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

log = logging.getLogger("ml.train.als")

RANK, MAX_ITER, REG_PARAM, ALPHA = 16, 8, 0.1, 10.0
TOP_N = 50
CANDIDATES = 150  # over-fetch, then drop already-watched titles
ACTIVE_USERS = min(max(int(os.getenv("ALS_ACTIVE_USERS", "10000")), 5000), 10000)
ACTIVE_WINDOW_DAYS = 7
EVAL_HOLDOUT_DAYS = 3
EVAL_USERS = 3000
REDIS_CHUNK = 1000


def spark_session() -> SparkSession:
    return (SparkSession.builder.appName("streampulse-als")
            .master(os.getenv("ALS_SPARK_MASTER", "local[4]"))
            .config("spark.driver.memory", os.getenv("ALS_DRIVER_MEMORY", "2g"))
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def confidence(hist):
    return hist.groupBy("user_id", "content_id").agg(F.log1p(F.sum("watch_minutes")).alias("confidence"))


def fit(conf_df, seed: int = 42):
    users = StringIndexer(inputCol="user_id", outputCol="u").fit(conf_df)
    items = StringIndexer(inputCol="content_id", outputCol="i").fit(conf_df)
    data = items.transform(users.transform(conf_df)).withColumn("u", F.col("u").cast("int")) \
        .withColumn("i", F.col("i").cast("int"))
    als = ALS(rank=RANK, maxIter=MAX_ITER, regParam=REG_PARAM, alpha=ALPHA, implicitPrefs=True,
              userCol="u", itemCol="i", ratingCol="confidence", coldStartStrategy="drop",
              nonnegative=True, seed=seed)
    return als.fit(data), users, items, data


def top_unseen(spark, model, users_idx, items_idx, data, user_ids_df, k: int):
    """Top-k unseen recommendations for the given users -> DataFrame(user_id, content_id, score, rank)."""
    subset = users_idx.transform(user_ids_df).select(F.col("u").cast("int").alias("u")).distinct()
    recs = (model.recommendForUserSubset(subset, CANDIDATES)
            .select("u", F.explode("recommendations").alias("r"))
            .select("u", F.col("r.i").alias("i"), F.col("r.rating").alias("score")))
    recs = recs.join(data.select("u", "i"), ["u", "i"], "left_anti")
    w = Window.partitionBy("u").orderBy(F.desc("score"))
    recs = recs.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= k)
    u_labels = spark.createDataFrame(list(enumerate(users_idx.labels)), ["u", "user_id"])
    i_labels = spark.createDataFrame(list(enumerate(items_idx.labels)), ["i", "content_id"])
    return recs.join(F.broadcast(u_labels), "u").join(F.broadcast(i_labels), "i") \
        .select("user_id", "content_id", "score", "rank")


def evaluate(spark, hist) -> dict:
    cutoff = hist.agg(F.max("started_at")).first()[0][:10]
    cutoff_ts = F.date_sub(F.to_date(F.lit(cutoff)), EVAL_HOLDOUT_DAYS - 1)
    train = hist.filter(F.to_date("started_at") < cutoff_ts)
    test = hist.filter(F.to_date("started_at") >= cutoff_ts).select("user_id", "content_id").distinct()
    conf = confidence(train)
    model, u_idx, i_idx, data = fit(conf)
    test = test.join(conf.select("user_id", "content_id"), ["user_id", "content_id"], "left_anti")
    eval_users = (test.select("user_id").distinct().join(conf.select("user_id").distinct(), "user_id")
                  .orderBy(F.rand(7)).limit(EVAL_USERS).cache())
    n_users = eval_users.count()
    als_top = top_unseen(spark, model, u_idx, i_idx, data, eval_users, 10)
    als_hits = als_top.join(test, ["user_id", "content_id"]).count()

    popular = [r["content_id"] for r in conf.groupBy("content_id").agg(F.sum("confidence").alias("m"))
               .orderBy(F.desc("m")).limit(200).collect()]
    pop_df = spark.createDataFrame([(c, n) for n, c in enumerate(popular)], ["content_id", "prank"])
    seen = conf.select("user_id", "content_id")
    pop = (eval_users.crossJoin(pop_df).join(seen, ["user_id", "content_id"], "left_anti")
           .withColumn("rank", F.row_number().over(Window.partitionBy("user_id").orderBy("prank")))
           .filter(F.col("rank") <= 10))
    pop_hits = pop.join(test, ["user_id", "content_id"]).count()
    return {"holdout_days": EVAL_HOLDOUT_DAYS, "eval_users": n_users,
            "precision_at_10_als": round(als_hits / (10 * max(n_users, 1)), 4),
            "precision_at_10_popularity": round(pop_hits / (10 * max(n_users, 1)), 4)}


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ap = argparse.ArgumentParser(description="ALS precompute -> Redis rec:{user_id}")
    ap.add_argument("--eval", action="store_true", help="also report precision@10 vs popularity")
    args = ap.parse_args()

    t0 = time.time()
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    hist = (spark.read.parquet(str(VIEWING_HISTORY_DIR))
            .filter(F.col("content_id") != MATCH_CONTENT_ID).cache())
    conf = confidence(hist).cache()
    model, u_idx, i_idx, data = fit(conf)
    log.info("ALS fitted (rank=%d, maxIter=%d) on %d pairs in %.1fs", RANK, MAX_ITER, conf.count(), time.time() - t0)

    # Active users: most views in the last 7 days of history, then overall; demo viewer always in.
    last_day = hist.agg(F.max("started_at")).first()[0][:10]
    recent_from = F.date_sub(F.to_date(F.lit(last_day)), ACTIVE_WINDOW_DAYS - 1)
    activity = hist.groupBy("user_id").agg(
        F.sum(F.when(F.to_date("started_at") >= recent_from, 1).otherwise(0)).alias("recent_views"),
        F.count("*").alias("views"))
    active = [r["user_id"] for r in activity.orderBy(F.desc("recent_views"), F.desc("views"), "user_id")
              .limit(ACTIVE_USERS).collect()]
    if DEMO_USER_ID not in active:
        active = active[:ACTIVE_USERS - 1] + [DEMO_USER_ID]
    active_df = spark.createDataFrame([(u,) for u in active], ["user_id"])

    recs = top_unseen(spark, model, u_idx, i_idx, data, active_df, TOP_N)
    grouped = recs.groupBy("user_id").agg(F.sort_array(F.collect_list(F.struct("rank", "content_id", "score")))
                                          .alias("items")).collect()

    r = redis_client()
    written = 0
    for i in range(0, len(grouped), REDIS_CHUNK):
        pipe = r.pipeline(transaction=False)
        for row in grouped[i:i + REDIS_CHUNK]:
            items = [{"content_id": it["content_id"], "score": round(float(it["score"]), 4)} for it in row["items"]]
            pipe.set(f"rec:{row['user_id']}", json.dumps(items, separators=(",", ":")))
            written += 1
        pipe.execute()
    # Drop rec:{user_id} keys from earlier runs whose user is no longer in the active set,
    # so Redis holds exactly the 5,000-10,000 users of this run (rec:popular:* is untouched).
    keep = {f"rec:{row['user_id']}" for row in grouped}
    stale = [k for k in r.scan_iter(match="rec:U-*", count=5000) if k not in keep]
    for i in range(0, len(stale), REDIS_CHUNK):
        r.delete(*stale[i:i + REDIS_CHUNK])
    demo_ok = r.exists(f"rec:{DEMO_USER_ID}") == 1
    if not demo_ok:
        raise SystemExit(f"rec:{DEMO_USER_ID} was not written; demo viewer must always have ALS recs")

    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    model.write().overwrite().save(str(MODELS_DIR / ALS_MODEL_VERSION))
    report = {
        "model_version": ALS_MODEL_VERSION,
        "params": {"rank": RANK, "maxIter": MAX_ITER, "regParam": REG_PARAM, "alpha": ALPHA, "implicitPrefs": True},
        "users_in_history": len(u_idx.labels),
        "titles_in_history": len(i_idx.labels),
        "active_users_requested": ACTIVE_USERS,
        "rec_keys_written": written,
        "stale_rec_keys_removed": len(stale),
        "top_n": TOP_N,
        "demo_user_included": demo_ok,
        "trained_at": utc_now_iso(),
    }
    if args.eval:
        report["evaluation"] = evaluate(spark, hist)
    report["seconds"] = round(time.time() - t0, 1)
    (MODELS_DIR / f"{ALS_MODEL_VERSION}.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    r.hset("metrics:ml", mapping={"als_model_version": ALS_MODEL_VERSION, "als_users_loaded": written,
                                  "als_trained_at": report["trained_at"]})
    print(json.dumps(report, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()

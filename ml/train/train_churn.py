"""A-4: train the in-session churn model (LightGBM binary classifier).

Input : /data/history/session_logs/*.parquet  (simulator HISTORY mode, label quit_within_2min)
Output: /data/models/churn-lgbm-v1.txt           LightGBM text model (loaded by ml-scorer)
        /data/models/churn-lgbm-v1.metrics.json  AUC, precision/recall @ 0.3 (operating) and 0.6 (contract), feature importance

Features come from ml/churn_features.py (same code the scorer runs online), order frozen in
ml/features.json. node_rebuffer_ratio is rebuilt offline exactly like Spark's 1-minute
tumbling window per cdn_node (sum(buffering_ms) / (count x 10000)).

Run:  python -m train.train_churn      (inside the ml-scorer image, cwd /app)
"""

from __future__ import annotations

import json
import logging
import sys
import time
import zlib
from pathlib import Path

import lightgbm as lgb
import numpy as np
import pandas as pd
from sklearn.metrics import precision_score, recall_score, roc_auc_score

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from churn_features import CATEGORICAL, FEATURES, SessionState  # noqa: E402
from common import (CHURN_MODEL_PATH, CHURN_MODEL_VERSION, CHURN_REPORT_PATH, MODELS_DIR,  # noqa: E402
                    SESSION_LOGS_DIR, utc_now_iso)

log = logging.getLogger("ml.train.churn")
THRESHOLD = 0.3            # operating threshold used by ml-scorer
CONTRACT_THRESHOLD = 0.6   # PROJECT_RULES A-4 reporting threshold
VALID_FRACTION = 0.2
PARAMS = {
    "objective": "binary",
    "metric": "auc",
    "learning_rate": 0.05,
    "num_leaves": 31,
    "min_data_in_leaf": 50,
    "feature_fraction": 0.9,
    "bagging_fraction": 0.8,
    "bagging_freq": 1,
    "seed": 42,
    "verbose": -1,
}


def check_feature_contract() -> None:
    spec = json.loads((Path(__file__).resolve().parents[1] / "features.json").read_text(encoding="utf-8"))
    frozen = [f["name"] for f in spec["features"]["churn"]]
    if frozen != FEATURES:
        raise SystemExit(f"feature order drift: features.json={frozen} vs churn_features.FEATURES={FEATURES}")


def load_logs() -> pd.DataFrame:
    files = sorted(SESSION_LOGS_DIR.glob("*.parquet"))
    if not files:
        raise SystemExit(f"no session logs in {SESSION_LOGS_DIR}; run the simulator in SIM_MODE=HISTORY first")
    df = pd.concat((pd.read_parquet(f) for f in files), ignore_index=True)
    # Resolution-independent epoch ms (pandas 3 parses to datetime64[us], so astype(int64) is not ns).
    ts = pd.to_datetime(df["timestamp"], utc=True, format="ISO8601")
    df["ts_ms"] = (ts - pd.Timestamp("1970-01-01", tz="UTC")) // pd.Timedelta(milliseconds=1)
    if not df["ts_ms"].between(1_000_000_000_000, 10_000_000_000_000).all():
        raise SystemExit("timestamp -> epoch ms conversion produced out-of-range values")
    return df.sort_values(["session_id", "ts_ms"], kind="stable").reset_index(drop=True)


def node_window_ratio(df: pd.DataFrame) -> np.ndarray:
    minute = df["ts_ms"] // 60_000
    grp = df.groupby([df["cdn_node"], minute])["buffering_ms"]
    ratio = grp.transform("sum") / (grp.transform("count") * 10_000)
    return ratio.to_numpy(dtype=float)


def build_matrix(df: pd.DataFrame) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    node_ratio = node_window_ratio(df)
    sid = df["session_id"].to_numpy()
    ts = df["ts_ms"].to_numpy()
    bitrate = df["bitrate_kbps"].to_numpy()
    buf = df["buffering_ms"].to_numpy()
    dropped = df["dropped_frames"].to_numpy()
    device = df["device"].to_numpy()
    event = df["event"].to_numpy()
    label = df["quit_within_2min"].to_numpy()

    X, y, groups = [], [], []
    state, current = None, None
    for i in range(len(df)):
        if sid[i] != current:
            current, state = sid[i], SessionState()
        if event[i] == "stop":  # the scorer drops the session on stop; nothing to predict
            continue
        state.update(int(ts[i]), int(bitrate[i]), int(buf[i]), int(dropped[i]))
        X.append(state.features(int(ts[i]), int(bitrate[i]), str(device[i]), float(node_ratio[i])))
        y.append(int(label[i]))
        groups.append(sid[i])
    return np.asarray(X, dtype=np.float64), np.asarray(y, dtype=np.int8), np.asarray(groups)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    t0 = time.time()
    check_feature_contract()
    df = load_logs()
    log.info("loaded %d rows / %d sessions", len(df), df["session_id"].nunique())
    X, y, groups = build_matrix(df)

    # Split by session so no session leaks across train/validation.
    in_valid = np.array([zlib.crc32(g.encode()) % 100 < VALID_FRACTION * 100 for g in groups])
    cat_idx = [FEATURES.index(c) for c in CATEGORICAL]
    dtrain = lgb.Dataset(X[~in_valid], y[~in_valid], feature_name=FEATURES, categorical_feature=cat_idx)
    dvalid = lgb.Dataset(X[in_valid], y[in_valid], reference=dtrain)
    booster = lgb.train(PARAMS, dtrain, num_boost_round=400, valid_sets=[dvalid],
                        callbacks=[lgb.early_stopping(30, verbose=False), lgb.log_evaluation(50)])

    p = booster.predict(X[in_valid], num_iteration=booster.best_iteration)
    yv = y[in_valid]
    pred = (p >= THRESHOLD).astype(int)
    report = {
        "model_version": CHURN_MODEL_VERSION,
        "trained_at": utc_now_iso(),
        "rows_train": int((~in_valid).sum()),
        "rows_valid": int(in_valid.sum()),
        "positive_rate": round(float(y.mean()), 4),
        "best_iteration": int(booster.best_iteration),
        "auc": round(float(roc_auc_score(yv, p)), 4),
        "threshold": THRESHOLD,
        "precision_at_threshold": round(float(precision_score(yv, pred, zero_division=0)), 4),
        "recall_at_threshold": round(float(recall_score(yv, pred, zero_division=0)), 4),
        "flagged_rate_at_threshold": round(float(pred.mean()), 4),
        "contract_threshold": CONTRACT_THRESHOLD,
        "precision_at_contract_threshold": round(float(precision_score(yv, p >= CONTRACT_THRESHOLD,
                                                                       zero_division=0)), 4),
        "recall_at_contract_threshold": round(float(recall_score(yv, p >= CONTRACT_THRESHOLD,
                                                                 zero_division=0)), 4),
        "features": FEATURES,
        "feature_importance_gain": {f: round(float(v), 1) for f, v in
                                    zip(FEATURES, booster.feature_importance("gain"))},
        "train_seconds": round(time.time() - t0, 1),
    }

    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    booster.save_model(str(CHURN_MODEL_PATH), num_iteration=booster.best_iteration)
    CHURN_REPORT_PATH.write_text(json.dumps(report, indent=2), encoding="utf-8")
    log.info("saved %s", CHURN_MODEL_PATH)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()

"""Shared settings and helpers for the ML layer (reference loader, trainers, scorer).

Hosts, ports and paths come from the environment (.env via docker compose `env_file`).
All timestamps are UTC ISO-8601 with milliseconds, e.g. 2026-12-13T09:15:02.123Z.
"""

from __future__ import annotations

import os
import time
from datetime import datetime, timezone
from pathlib import Path

DATA_DIR = Path(os.getenv("DATA_DIR", "/data"))
REFERENCE_DIR = Path(os.getenv("REFERENCE_DIR", str(DATA_DIR / "reference")))
HISTORY_DIR = Path(os.getenv("HISTORY_DIR", str(DATA_DIR / "history")))
MODELS_DIR = Path(os.getenv("MODELS_DIR", str(DATA_DIR / "models")))
CONTRACTS_DIR = Path(os.getenv("CONTRACTS_DIR", "/contracts"))

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9092,kafka3:9092")
ML_SCORER_PORT = int(os.getenv("ML_SCORER_PORT", "8002"))

DEMO_USER_ID = os.getenv("DEMO_USER_ID", "U-00001")
DEMO_SESSION_ID = os.getenv("DEMO_SESSION_ID", "S-DEMO-001")
MATCH_CONTENT_ID = "MATCH-FINAL-001"

CHURN_MODEL_VERSION = "churn-lgbm-v1"
CHURN_MODEL_PATH = MODELS_DIR / f"{CHURN_MODEL_VERSION}.txt"
CHURN_REPORT_PATH = MODELS_DIR / f"{CHURN_MODEL_VERSION}.metrics.json"
ALS_MODEL_VERSION = "als-implicit-v1"

CATALOGUE_PATH = REFERENCE_DIR / "catalogue.parquet"
USERS_PATH = REFERENCE_DIR / "users.parquet"
VIEWING_HISTORY_DIR = HISTORY_DIR / "viewing_history"
SESSION_LOGS_DIR = HISTORY_DIR / "session_logs"

# Producer settings mandated for every producer (contracts/topics.json).
PRODUCER_DEFAULTS = {
    "acks": "all",
    "enable.idempotence": True,
    "linger.ms": 20,
    "compression.type": "lz4",
    "batch.size": 65536,
}


def iso_ms(epoch_s: float) -> str:
    dt = datetime.fromtimestamp(epoch_s, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def utc_now_iso() -> str:
    return iso_ms(time.time())


def parse_iso_ms(ts: str) -> int | None:
    """ISO-8601 (Z or offset) -> epoch milliseconds; None when unparseable."""
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def redis_client():
    import redis

    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True,
                       socket_connect_timeout=3, socket_timeout=5, health_check_interval=30)

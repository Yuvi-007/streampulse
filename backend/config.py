"""Runtime settings. Every host, port and URL comes from the environment (.env via compose);
the defaults are the Docker service names from infra/docker-compose.yml."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path


def _env(name: str, default: str) -> str:
    value = os.getenv(name, "").strip()
    return value or default


REDIS_HOST = _env("REDIS_HOST", "redis")
REDIS_PORT = int(_env("REDIS_PORT", "6379"))
KAFKA_BOOTSTRAP_SERVERS = _env("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9092,kafka3:9092")
ML_SCORER_URL = _env("ML_SCORER_URL", "http://ml-scorer:8002").rstrip("/")
SIMULATOR_URL = _env("SIMULATOR_URL", "http://simulator:8001").rstrip("/")
LAKE_DIR = Path(_env("LAKE_DIR", "/data/lake"))
CONTRACTS_DIR = Path(_env("CONTRACTS_DIR", "/contracts"))
DEMO_SESSION_ID = _env("DEMO_SESSION_ID", "S-DEMO-001")
DEMO_USER_ID = _env("DEMO_USER_ID", "U-00001")
CORS_ORIGINS = [o.strip() for o in _env(
    "CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173").split(",") if o.strip()]
AUTO_SWITCH_ENABLED = _env("AUTO_SWITCH_ENABLED", "false").lower() in ("1", "true", "yes")
AUTO_SWITCH_PERCENT = float(_env("AUTO_SWITCH_PERCENT", "60"))

# Kafka topics (contracts/topics.json): the backend only ever produces to these two.
TOPIC_CDN_COMMANDS = "cdn_commands"
TOPIC_ENGAGEMENT = "engagement_event"

ENGAGEMENT_ACTIONS = ("like", "share", "watchlist", "search", "click_recommendation")
BITRATE_LADDER = {400: "240p", 800: "360p", 1500: "480p", 3000: "720p", 6000: "1080p"}


def load_cdn_nodes() -> list[dict]:
    try:
        return json.loads((CONTRACTS_DIR / "cities.json").read_text())["cdn_nodes"]
    except (OSError, ValueError, KeyError):
        return []


def utc_iso_ms(dt: datetime | None = None) -> str:
    dt = dt or datetime.now(timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def quality_label(bitrate_kbps: int | None) -> str | None:
    if not bitrate_kbps:
        return None
    best = None
    for rung, label in sorted(BITRATE_LADDER.items()):
        if bitrate_kbps >= rung:
            best = label
    return best or "240p"

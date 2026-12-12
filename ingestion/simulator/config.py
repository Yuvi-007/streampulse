"""Simulator settings, read from the environment (.env via docker compose env_file)."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

HISTORY_MIN_ROWS = 250_000
HISTORY_MAX_ROWS = 300_000


def _first_existing(*candidates: Path) -> Path:
    for path in candidates:
        if path.exists():
            return path
    return candidates[0]


@dataclass(frozen=True)
class Settings:
    mode: str
    sessions_base: int
    kafka_bootstrap: str | None
    redis_host: str | None
    redis_port: int
    demo_session_id: str
    demo_user_id: str
    contracts_dir: Path
    reference_dir: Path
    history_dir: Path
    history_rows: int
    history_sessions: int
    seed: int | None


def load_settings() -> Settings:
    mode = os.getenv("SIM_MODE", "LIVE").strip().upper()
    if mode not in ("LIVE", "HISTORY"):
        raise ValueError(f"SIM_MODE must be LIVE or HISTORY, got {mode!r}")

    # In Docker: /contracts and /data mounts. Locally: <repo>/contracts and <repo>/data.
    here = Path(__file__).resolve().parent
    repo = here.parents[1] if len(here.parents) > 1 else here
    contracts = Path(os.getenv("CONTRACTS_DIR") or _first_existing(Path("/contracts"), repo / "contracts"))
    data_root = _first_existing(Path("/data"), repo / "data")

    rows = int(os.getenv("SIM_HISTORY_ROWS", "280000"))
    rows = max(HISTORY_MIN_ROWS, min(HISTORY_MAX_ROWS, rows))
    seed = os.getenv("SIM_SEED")

    return Settings(
        mode=mode,
        sessions_base=int(os.getenv("SIM_SESSIONS_BASE", "10000")),
        kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        redis_host=os.getenv("REDIS_HOST"),
        redis_port=int(os.getenv("REDIS_PORT", "6379")),
        demo_session_id=os.getenv("DEMO_SESSION_ID", "S-DEMO-001"),
        demo_user_id=os.getenv("DEMO_USER_ID", "U-00001"),
        contracts_dir=contracts,
        reference_dir=Path(os.getenv("SIM_REFERENCE_DIR") or data_root / "reference"),
        history_dir=Path(os.getenv("SIM_HISTORY_DIR") or data_root / "history" / "session_logs"),
        history_rows=rows,
        history_sessions=int(os.getenv("SIM_HISTORY_SESSIONS", "1000")),
        seed=int(seed) if seed else None,
    )

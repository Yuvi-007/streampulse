"""SIM_MODE=HISTORY: labeled session logs for churn training (PROJECT_RULES.md section 6, v1.1 item 11).

Runs the SAME Engine as LIVE in virtual time (10 s per tick) with random CDN faults and simulated
ml-scorer step-downs, then labels each heartbeat row `quit_within_2min` = 1 when that session
stops within 120 s of the row's timestamp. Output: Parquet parts in SIM_HISTORY_DIR
(default /data/history/session_logs/), 250K-300K rows.

CLI (one-off): docker compose -f infra/docker-compose.yml run --rm -e SIM_MODE=HISTORY simulator python history.py
"""
from __future__ import annotations

import json
import logging
import random
import shutil
import time
from pathlib import Path
from typing import Callable

import pyarrow as pa
import pyarrow.parquet as pq

from config import Settings, load_settings
from engine import HEARTBEAT_S, LADDER, Engine, Reference, Session, iso_ms, load_reference, now_iso

log = logging.getLogger("simulator.history")

LABEL_HORIZON_S = 120
ROWS_PER_FILE = 100_000
FAULT_START_P = 1 / 30  # a new CDN incident roughly every 5 virtual minutes
FAULT_TICKS = (18, 48)  # 3-8 minutes
FAULT_RATE = (0.03, 0.12)
ASSIST_P = 0.25  # chance per at-risk heartbeat that the (simulated) scorer lowers bitrate
ASSIST_R60 = 0.04

SCHEMA = pa.schema([
    ("session_id", pa.string()),
    ("user_id", pa.string()),
    ("content_id", pa.string()),
    ("cdn_node", pa.string()),
    ("city", pa.string()),
    ("device", pa.string()),
    ("bitrate_kbps", pa.int32()),
    ("buffering_ms", pa.int32()),
    ("dropped_frames", pa.int32()),
    ("event", pa.string()),
    ("timestamp", pa.string()),  # UTC ISO-8601 with ms, same as the Kafka contract
    ("quit_within_2min", pa.int8()),
])
EVENT_FIELDS = [f.name for f in SCHEMA if f.name != "quit_within_2min"]


def generate(settings: Settings, ref: Reference, progress: Callable[[dict], None] | None = None) -> dict:
    started = time.monotonic()
    rng = random.Random(settings.seed)
    engine = Engine(ref, rng)
    target_rows = settings.history_rows
    concurrent = max(100, settings.history_sessions)
    horizon_ticks = LABEL_HORIZON_S // HEARTBEAT_S

    ticks_needed = -(-target_rows // concurrent) + horizon_ticks
    # Virtual window ends one hour before "now" so it never overlaps live data.
    t_start = float(int(time.time() - 3600 - ticks_needed * HEARTBEAT_S))

    cols: dict[str, list] = {name: [] for name in EVENT_FIELDS}
    labels = bytearray()
    open_rows: dict[str, list[tuple[int, float]]] = {}
    sessions: list[Session] = []
    phase: dict[str, float] = {}
    fault_until: dict[str, int] = {}
    stats = {"faults": 0, "assists": 0, "sessions": 0, "stops": 0}

    def spawn(now: float) -> None:
        s = engine.new_session(now)
        sessions.append(s)
        phase[s.session_id] = rng.uniform(0, HEARTBEAT_S)
        stats["sessions"] += 1

    for _ in range(concurrent):
        spawn(t_start)

    tick = 0
    recording = True
    horizon_left = horizon_ticks
    while recording or horizon_left > 0:
        base = t_start + tick * HEARTBEAT_S

        # CDN incidents come and go on random nodes.
        for node, until in list(fault_until.items()):
            if tick >= until:
                engine.clear_fault(node)
                del fault_until[node]
        if rng.random() < FAULT_START_P:
            node = rng.choice([n for n in ref.nodes if n not in fault_until])
            engine.set_fault(node, rng.uniform(*FAULT_RATE))
            fault_until[node] = tick + rng.randint(*FAULT_TICKS)
            stats["faults"] += 1

        survivors: list[Session] = []
        for s in sessions:
            ts = base + phase[s.session_id]
            # Stand-in for ml-scorer: step at-risk sessions down so the data shows interventions.
            if s.rebuffer_ratio_60s() > ASSIST_R60 and s.bitrate > LADDER[0] and rng.random() < ASSIST_P:
                engine.apply_lower_bitrate(s, None)
                stats["assists"] += 1
            ev = engine.step(s, ts)
            sid = s.session_id
            if recording:
                for name in EVENT_FIELDS:
                    cols[name].append(ev[name])
                labels.append(0)
                open_rows.setdefault(sid, []).append((len(labels) - 1, ts))
            if s.alive:
                survivors.append(s)
                continue
            stats["stops"] += 1
            cutoff = ts - LABEL_HORIZON_S
            for row_idx, row_ts in reversed(open_rows.pop(sid, [])):
                if row_ts < cutoff:
                    break
                labels[row_idx] = 1
            phase.pop(sid, None)
        sessions = survivors
        if recording:
            for _ in range(concurrent - len(sessions)):
                spawn(base + HEARTBEAT_S)
        tick += 1

        if recording and len(labels) >= target_rows:
            recording = False  # keep stepping 2 more virtual minutes so late rows get honest labels
        elif not recording:
            horizon_left -= 1
        if progress and tick % 50 == 0:
            progress({"rows": len(labels), "target_rows": target_rows, "tick": tick})

    rows = len(labels)
    positives = sum(labels)
    table = pa.table({**{name: cols[name] for name in EVENT_FIELDS}, "quit_within_2min": list(labels)}, schema=SCHEMA)
    out_dir = settings.history_dir
    files = _write_parts(table, out_dir)

    manifest = {
        "rows": rows,
        "positives": positives,
        "positive_rate": round(positives / rows, 4) if rows else 0.0,
        "sessions": stats["sessions"],
        "stops": stats["stops"],
        "cdn_faults": stats["faults"],
        "simulated_step_downs": stats["assists"],
        "virtual_start": iso_ms(t_start),
        "virtual_end": iso_ms(t_start + tick * HEARTBEAT_S),
        "label": f"quit_within_2min = session emits 'stop' within {LABEL_HORIZON_S} s after the row timestamp",
        "files": files,
        "columns": [f.name for f in SCHEMA],
        "seed": settings.seed,
        "reference_source": ref.source,
        "generated_at": now_iso(),
        "generation_seconds": round(time.monotonic() - started, 1),
    }
    (out_dir / "_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    log.info("HISTORY done: %d rows (%.2f%% positive) in %.1fs -> %s",
             rows, 100 * manifest["positive_rate"], manifest["generation_seconds"], out_dir)
    return manifest


def _write_parts(table: pa.Table, out_dir: Path) -> list[str]:
    """Write to a temp dir, then swap in so readers never see a half-written dataset."""
    out_dir.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_dir.parent / f".{out_dir.name}.tmp"
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir()
    files = []
    for i, offset in enumerate(range(0, table.num_rows, ROWS_PER_FILE)):
        name = f"part-{i:05d}.parquet"
        pq.write_table(table.slice(offset, ROWS_PER_FILE), tmp / name, compression="snappy")
        files.append(name)
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in list(out_dir.glob("part-*.parquet")) + [out_dir / "_manifest.json"]:
        old.unlink(missing_ok=True)
    for name in files:
        shutil.move(str(tmp / name), str(out_dir / name))
    shutil.rmtree(tmp, ignore_errors=True)
    return files


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.Formatter.converter = time.gmtime
    settings = load_settings()
    ref = load_reference(settings.contracts_dir, settings.reference_dir, settings.demo_user_id)
    manifest = generate(settings, ref, progress=lambda p: log.info("progress %s", p))
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()

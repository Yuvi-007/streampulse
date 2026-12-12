"""StreamPulse simulator + control API (FastAPI on :8001).

SIM_MODE=LIVE    -> stream to Kafka, metrics:sim to Redis, control endpoints below.
SIM_MODE=HISTORY -> generate labeled session logs to Parquet once at startup, then idle (state via /control/state).
"""
from __future__ import annotations

import logging
import threading
import time
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from config import load_settings
from engine import load_reference, now_iso

logging.basicConfig(level=logging.INFO, format="%(asctime)sZ %(levelname)s %(name)s: %(message)s")
logging.Formatter.converter = time.gmtime
log = logging.getLogger("simulator")

settings = load_settings()
reference = load_reference(settings.contracts_dir, settings.reference_dir, settings.demo_user_id)


class HistoryJob:
    def __init__(self):
        self.status = "idle"
        self.progress: dict = {}
        self.result: dict | None = None
        self.error: str | None = None
        self.started_at: str | None = None
        self._lock = threading.Lock()

    def start(self) -> bool:
        with self._lock:
            if self.status == "running":
                return False
            self.status, self.progress, self.result, self.error = "running", {}, None, None
            self.started_at = now_iso()
        threading.Thread(target=self._run, name="history", daemon=True).start()
        return True

    def _run(self) -> None:
        from history import generate

        try:
            self.result = generate(settings, reference, progress=self._on_progress)
            self.status = "done"
        except Exception as exc:  # surfaced through /control/state
            log.exception("HISTORY generation failed")
            self.error, self.status = str(exc), "failed"

    def _on_progress(self, p: dict) -> None:
        self.progress = p
        log.info("HISTORY progress %d/%d rows", p["rows"], p["target_rows"])

    def state(self) -> dict:
        return {
            "mode": "HISTORY",
            "status": self.status,
            "progress": self.progress,
            "result": self.result,
            "error": self.error,
            "started_at": self.started_at,
            "output_dir": str(settings.history_dir),
            "target_rows": settings.history_rows,
            "server_ts": now_iso(),
        }


sim = None
history_job = HistoryJob()


@asynccontextmanager
async def lifespan(_: FastAPI):
    global sim
    if settings.mode == "LIVE":
        from live import LiveSimulator

        sim = LiveSimulator(settings, reference)
        await sim.start()
    else:
        history_job.start()
    yield
    if sim is not None:
        await sim.stop()


app = FastAPI(title="StreamPulse Simulator Control API", version="1.1.0", lifespan=lifespan)


def live():
    if sim is None:
        raise HTTPException(status_code=409, detail=f"simulator is in {settings.mode} mode; live controls need SIM_MODE=LIVE")
    return sim


def check_node(node: str) -> str:
    if node not in reference.nodes:
        raise HTTPException(status_code=422, detail=f"unknown cdn_node {node!r}; expected one of {sorted(reference.nodes)}")
    return node


# ---------------------------------------------------------------- request bodies
class SurgeBody(BaseModel):
    factor: float = Field(5.0, ge=0.1, le=10.0)


class CdnFaultBody(BaseModel):
    node: str = "PUN-01"
    buffer_rate: float = Field(0.08, ge=0.0, le=1.0, description="target rebuffer ratio on this node; <=0.003 clears it")


class CdnRecoverBody(BaseModel):
    node: str | None = Field(None, description="omit to clear every node")


class ShiftBody(BaseModel):
    from_node: str
    to_node: str
    percent: float = Field(60, ge=0, le=100)


class ResetBody(BaseModel):
    pause: bool = False
    reset_counters: bool = True


class InjectBadBody(BaseModel):
    count: int = Field(5, ge=1, le=1000)
    kind: Literal["json", "missing_field", "out_of_range", "mixed"] = "json"


# ---------------------------------------------------------------- routes
@app.get("/health")
def health():
    return {"status": "ok", "service": "simulator", "mode": settings.mode, "server_ts": now_iso()}


@app.get("/control/state")
async def state():
    return sim.state() if sim is not None else history_job.state()


@app.post("/control/surge")
async def surge(body: SurgeBody):
    s = live()
    s.set_surge(body.factor)
    return s.state()


@app.post("/control/cdn-fault")
async def cdn_fault(body: CdnFaultBody):
    s = live()
    s.set_fault(check_node(body.node), body.buffer_rate)
    return s.state()


@app.post("/control/cdn-recover")
async def cdn_recover(body: CdnRecoverBody | None = None):
    s = live()
    node = body.node if body else None
    s.clear_fault(check_node(node) if node else None)
    return s.state()


@app.post("/control/shift-traffic")
async def shift_traffic(body: ShiftBody):
    """Direct equivalent of a cdn_commands SHIFT_TRAFFIC message (the NOC normally goes through Kafka)."""
    s = live()
    if body.from_node == body.to_node:
        raise HTTPException(status_code=422, detail="from_node and to_node must differ")
    s.shift_traffic(check_node(body.from_node), check_node(body.to_node), body.percent, "api")
    return s.state()


@app.post("/control/match-end")
async def match_end():
    s = live()
    s.match_end()
    return s.state()


@app.post("/control/reset")
async def reset(body: ResetBody | None = None):
    s = live()
    body = body or ResetBody()
    s.reset(pause=body.pause, reset_counters=body.reset_counters)
    return s.state()


@app.post("/control/pause")
async def pause():
    s = live()
    s.pause()
    return s.state()


@app.post("/control/resume")
async def resume():
    s = live()
    s.resume()
    return s.state()


@app.post("/control/reset-counters")
async def reset_counters():
    s = live()
    s.reset_counters()
    return s.state()


@app.post("/control/inject-bad")
async def inject_bad(body: InjectBadBody | None = None):
    s = live()
    body = body or InjectBadBody()
    sent = s.inject_bad(body.count, body.kind)
    return {"injected": body.count, "by_kind": sent, "topic": "player_heartbeat", "server_ts": now_iso()}


@app.post("/control/history")
def run_history():
    if settings.mode != "HISTORY":
        raise HTTPException(status_code=409, detail="history generation runs only with SIM_MODE=HISTORY")
    if not history_job.start():
        raise HTTPException(status_code=409, detail="history generation already running")
    return history_job.state()

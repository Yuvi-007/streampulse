from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from pydantic import BaseModel

from consumers import SimulatorCommandConsumer
from producer import SimulatorEngine

REPO_ROOT = Path(__file__).resolve().parents[2]
engine = SimulatorEngine(REPO_ROOT)
command_consumer = SimulatorCommandConsumer(
    on_player_action=engine.apply_player_action,
    on_cdn_command=engine.apply_cdn_command,
)


class CdnFaultRequest(BaseModel):
    cdn_node: str = "PUN-01"


class InjectBadRequest(BaseModel):
    raw_payload: str | None = None


@asynccontextmanager
async def lifespan(_: FastAPI):
    engine.start()
    command_consumer.start()
    try:
        yield
    finally:
        command_consumer.stop()
        engine.stop()


app = FastAPI(title="StreamPulse Simulator Control API", lifespan=lifespan)


@app.get("/health")
def health():
    state = engine.get_state()
    return {
        "status": "ok" if state["running"] else "degraded",
        "service": "simulator",
        "running": state["running"],
        "scenario": state["scenario"],
    }


@app.get("/control/state")
def get_control_state():
    return engine.get_state()


@app.post("/control/surge")
def trigger_surge():
    return engine.set_scenario("surge")


@app.post("/control/cdn-fault")
def trigger_cdn_fault(body: CdnFaultRequest | None = None):
    node = body.cdn_node if body else "PUN-01"
    return engine.set_scenario("cdn-fault", fault_node=node)


@app.post("/control/match-end")
def trigger_match_end():
    return engine.set_scenario("match-end")


@app.post("/control/reset")
def trigger_reset():
    return engine.set_scenario("reset")


@app.post("/control/inject-bad")
def inject_bad(body: InjectBadRequest | None = None):
    raw = body.raw_payload if body else None
    return engine.inject_bad_event(raw_payload=raw)

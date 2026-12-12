# from fastapi import FastAPI
# app = FastAPI(title="StreamPulse Backend API")

# @app.get("/api/health")
# def health():
#     return {"status": "skeleton_ok", "service": "backend"}

import os
from datetime import datetime, timezone
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(
    title="StreamPulse API",
    version="0.1.0-tminus",
    description="T-minus boilerplate shell — business routes unlock at 0:00 kick-off."
)

cors_origins = os.getenv("CORS_ORIGINS", "http://localhost:5173,http://localhost:80").split(",")

app.add_middleware(
    CORSMiddleware,
    allow_origins=[origin.strip() for origin in cors_origins],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "service": "streampulse-backend",
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
    }

# TODO (0:00 - R-1): Wire Redis Pub/Sub subscriber (ch:qoe, ch:alerts, ch:actions, ch:atrisk)
# TODO (0:00 - R-1): Wire Kafka producer (acks=all, enable.idempotence=true) for cdn_commands & engagement_event
# TODO (0:00 - R-2): Add WebSocket /ws/live + /noc, /viewer, /insights, /ops REST endpoints
"""StreamPulse backend (FastAPI :8000) - L7 API + WebSockets.

Live data path: Redis Pub/Sub (ch:qoe, ch:alerts, ch:actions, ch:atrisk, ch:metrics, ch:trending)
-> WebSocket fan-out. The backend never consumes Kafka; it only produces to cdn_commands
(manual / auto CDN switch) and engagement_event (viewer Like / Watchlist / Search).
"""

import asyncio
import logging
import re
import time
from collections import deque
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timezone
from typing import Literal

import httpx
import orjson
import redis.asyncio as aioredis
from fastapi import Body, FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field, field_validator
from redis.exceptions import RedisError

import gold
import recs
from bus import Hub, LatencyTracker, ViewerConn, normalize_metrics
from config import (
    AUTO_SWITCH_ENABLED,
    AUTO_SWITCH_PERCENT,
    CORS_ORIGINS,
    DEMO_SESSION_ID,
    DEMO_USER_ID,
    REDIS_HOST,
    REDIS_PORT,
    SIMULATOR_URL,
    TOPIC_CDN_COMMANDS,
    TOPIC_ENGAGEMENT,
    load_cdn_nodes,
    parse_iso,
    quality_label,
    utc_iso_ms,
)
from kafka_out import KafkaDeliveryError, KafkaOut

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("backend")

CHANNELS = ("ch:qoe", "ch:alerts", "ch:actions", "ch:atrisk", "ch:metrics", "ch:trending")
FEED_FLUSH_S = 1.0
ATRISK_REFRESH_S = 3.0
APP_METRICS_S = 1.0
AUTO_SWITCH_COOLDOWN_S = 60.0
SIM_STATE_CACHE_S = 1.5
VIEWER_TICK_S = 2.0
QUALITY_RESEND_S = 10.0
UP_NEXT_REFRESH_S = 30.0
ATRISK_TOP_N = 10
SESSION_ID_RE = re.compile(r"^S-[A-Za-z0-9-]{1,32}$")
USER_ID_RE = re.compile(r"^U-\d{1,8}$")


class State:
    def __init__(self) -> None:
        self.redis = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True,
                                    socket_timeout=3, socket_connect_timeout=3)
        self.http = httpx.AsyncClient()
        self.kafka = KafkaOut()
        self.hub = Hub()
        self.e2e = LatencyTracker()
        self.nodes = {n["cdn_node"]: n for n in load_cdn_nodes()}
        self.auto_switch = {"enabled": AUTO_SWITCH_ENABLED, "percent": int(AUTO_SWITCH_PERCENT),
                            "updated_at": utc_iso_ms()}
        self.auto_handled: dict[str, float] = {}  # from_node -> monotonic time of last auto switch
        self.commands: deque[dict] = deque(maxlen=20)
        self.action_buffer: deque[dict] = deque(maxlen=200)
        self.actions_recent: deque[dict] = deque(maxlen=25)
        self.atrisk_events: deque[dict] = deque(maxlen=200)
        self.atrisk_refreshed = 0.0
        self.sim_state: tuple[float, dict | None] = (0.0, None)
        self.tasks: list[asyncio.Task] = []
        self.bg: set[asyncio.Task] = set()

    def spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self.bg.add(task)
        task.add_done_callback(self.bg.discard)


S: State  # set in lifespan


def _loads(raw):
    try:
        return orjson.loads(raw)
    except (orjson.JSONDecodeError, TypeError):
        return raw


def _int(v) -> int | None:
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------- Redis readers
async def read_atrisk() -> dict:
    pipe = S.redis.pipeline(transaction=False)
    pipe.zcard("atrisk:sessions")
    pipe.get("recovered:count")
    pipe.zrevrange("atrisk:sessions", 0, ATRISK_TOP_N - 1, withscores=True)
    count, recovered, top = await pipe.execute()
    sessions = []
    if top:
        pipe = S.redis.pipeline(transaction=False)
        for sid, _ in top:
            pipe.hgetall(f"session:{sid}")
        sessions = await pipe.execute()
    items = []
    for (sid, score), sess in zip(top, sessions):
        sess = sess or {}
        bitrate = _int(sess.get("bitrate_kbps"))
        items.append({"session_id": sid, "churn_score": round(float(score), 4),
                      "cdn_node": sess.get("cdn_node"), "bitrate_kbps": bitrate,
                      "quality_label": quality_label(bitrate), "last_action": sess.get("last_action")})
    return {"count": int(count or 0), "recovered": _int(recovered) or 0, "top": items}


async def read_metrics() -> dict:
    summary = await S.redis.hgetall("metrics:summary")
    return normalize_metrics(summary, S.e2e.p95(), S.hub.clients)


async def read_alerts() -> list[dict]:
    raw = await S.redis.hgetall("alerts:active")
    alerts = []
    for key, val in raw.items():
        a = _loads(val)
        if isinstance(a, dict):
            a.setdefault("key", key)
            alerts.append(a)
    return sorted(alerts, key=lambda a: a.get("raised_at") or "", reverse=True)


async def read_trending() -> list[dict]:
    rows = await S.redis.zrevrange("trending:10m", 0, 9, withscores=True)
    if not rows:
        return []
    pipe = S.redis.pipeline(transaction=False)
    for cid, _ in rows:
        pipe.hget(f"catalog:{cid}", "title")
    titles = await pipe.execute()
    return [{"content_id": cid, "title": t, "growth": round(float(g), 4)} for (cid, g), t in zip(rows, titles)]


async def simulator_state() -> dict | None:
    ts, cached = S.sim_state
    if time.monotonic() - ts < SIM_STATE_CACHE_S:
        return cached
    try:
        resp = await S.http.get(f"{SIMULATOR_URL}/control/state", timeout=1.5)
        resp.raise_for_status()
        state = resp.json()
    except (httpx.HTTPError, ValueError):
        return cached  # keep the last good view; retry on the next call instead of caching a miss
    S.sim_state = (time.monotonic(), state)
    return state


async def viewer_session(session_id: str) -> dict:
    """session:{id} (ml-scorer) first; for the pinned demo viewer fall back to the simulator's
    own live view of that session so the quality badge is real even before the scorer runs."""
    sess = await S.redis.hgetall(f"session:{session_id}")
    bitrate = _int(sess.get("bitrate_kbps"))
    churn = sess.get("churn_score")
    out = {
        "session_id": session_id,
        "bitrate_kbps": bitrate,
        "quality_label": quality_label(bitrate),
        "churn_score": round(float(churn), 4) if churn not in (None, "") else None,
        "cdn_node": sess.get("cdn_node"),
        "last_action": sess.get("last_action"),
        "rebuffer_ratio_60s": None,
        "source": "ml-scorer" if sess else None,
    }
    if session_id == DEMO_SESSION_ID:
        state = await simulator_state()
        demo = (state or {}).get("demo_session") or {}
        if demo.get("session_id") == session_id:
            out["bitrate_kbps"] = out["bitrate_kbps"] or _int(demo.get("bitrate_kbps"))
            out["quality_label"] = quality_label(out["bitrate_kbps"])
            out["cdn_node"] = out["cdn_node"] or demo.get("cdn_node")
            out["rebuffer_ratio_60s"] = demo.get("rebuffer_ratio_60s")
            out["user_id"] = demo.get("user_id")
            out["content_id"] = demo.get("content_id")
            out["city"] = demo.get("city")
            out["source"] = out["source"] or "simulator"
    if out["bitrate_kbps"] is None:
        out["status"] = "unknown"
    elif out["churn_score"] is not None and out["churn_score"] >= 0.6:
        out["status"] = "at_risk"
    else:
        out["status"] = "watching"
    return out


# ---------------------------------------------------------------- CDN switch
async def issue_switch(from_node: str, to_node: str, percent: int, requested_by: str) -> dict:
    command = {"command": "SHIFT_TRAFFIC", "from_node": from_node, "to_node": to_node,
               "percent": percent, "requested_by": requested_by, "issued_at": utc_iso_ms()}
    delivery = await S.kafka.produce(TOPIC_CDN_COMMANDS, key=from_node, value=command)
    record = {**command, "kafka": delivery}
    S.commands.appendleft(record)
    await S.hub.broadcast_noc("command", record)
    log.info("SHIFT_TRAFFIC %s -> %s (%d%%) by %s", from_node, to_node, percent, requested_by)
    return record


async def maybe_auto_switch(alert: dict) -> None:
    if not S.auto_switch["enabled"] or alert.get("status") != "open" or alert.get("scope") != "cdn_node":
        return
    src, dst = alert.get("target"), alert.get("suggested_target")
    if not src or not dst or src == dst:
        return
    now = time.monotonic()
    if now - S.auto_handled.get(src, -AUTO_SWITCH_COOLDOWN_S) < AUTO_SWITCH_COOLDOWN_S:
        return
    S.auto_handled[src] = now
    try:
        await issue_switch(src, dst, S.auto_switch["percent"], "auto")
    except (KafkaDeliveryError, asyncio.TimeoutError, BufferError) as exc:
        S.auto_handled.pop(src, None)
        log.warning("auto-switch %s -> %s failed: %r", src, dst, exc)


# ---------------------------------------------------------------- Pub/Sub fan-out
async def handle_message(channel: str, raw) -> None:
    data = _loads(raw)
    if channel == "ch:qoe":
        await S.hub.broadcast_noc("qoe", data)
        # e2e = time this update reached the WebSocket fan-out - newest event in the batch.
        event_ts = parse_iso(data.get("batch_max_event_ts")) if isinstance(data, dict) else None
        if event_ts:
            S.e2e.record((datetime.now(timezone.utc) - event_ts).total_seconds() * 1000.0)
    elif channel == "ch:alerts":
        await S.hub.broadcast_noc("alert", data)
        if isinstance(data, dict):
            S.spawn(maybe_auto_switch(data))
    elif channel == "ch:metrics":
        summary = data if isinstance(data, dict) else {}
        await S.hub.broadcast_noc("metrics", normalize_metrics(summary, S.e2e.p95(), S.hub.clients))
    elif channel == "ch:trending":
        await S.hub.broadcast_noc("trending", data)
    elif channel == "ch:actions":
        events = data if isinstance(data, list) else [data]
        for ev in events:
            if not isinstance(ev, dict):
                continue
            S.action_buffer.append(ev)
            sid = ev.get("session_id")
            if sid and any(c.session_id == sid for c in S.hub.viewers):
                await S.hub.send_viewers("action", ev, session_id=sid)
                for c in S.hub.viewers:
                    if c.session_id == sid:
                        c.wake.set()
    elif channel == "ch:atrisk":
        events = data if isinstance(data, list) else [data]
        S.atrisk_events.extend(e for e in events if isinstance(e, dict))


async def pubsub_loop() -> None:
    while True:
        client = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True,
                                socket_connect_timeout=3, health_check_interval=30)
        pubsub = client.pubsub(ignore_subscribe_messages=True)
        try:
            await pubsub.subscribe(*CHANNELS)
            log.info("subscribed to %s", ", ".join(CHANNELS))
            async for msg in pubsub.listen():
                if msg.get("type") != "message":
                    continue
                try:
                    await handle_message(msg["channel"], msg["data"])
                except Exception:
                    log.exception("failed to fan out %s", msg.get("channel"))
        except asyncio.CancelledError:
            raise
        except (RedisError, OSError) as exc:
            log.warning("redis pub/sub lost (%r); reconnecting in 1 s", exc)
            await asyncio.sleep(1.0)
        finally:
            with suppress(Exception):
                await pubsub.aclose()
            with suppress(Exception):
                await client.aclose()


async def feed_loop() -> None:
    """Batches the high-rate ml-scorer channels (actions / at-risk) into one NOC push per second."""
    while True:
        await asyncio.sleep(FEED_FLUSH_S)
        try:
            if S.action_buffer:
                batch = list(S.action_buffer)
                S.action_buffer.clear()
                for ev in batch:
                    S.actions_recent.appendleft(ev)
                await S.hub.broadcast_noc("action", {"items": batch[-25:][::-1], "batch_count": len(batch)})

            now = time.monotonic()
            if S.atrisk_events or now - S.atrisk_refreshed >= ATRISK_REFRESH_S:
                events = list(S.atrisk_events)[-25:][::-1]
                S.atrisk_events.clear()
                S.atrisk_refreshed = now
                # Pushed on every refresh (even unchanged) so the NOC tile shows real freshness.
                summary = await read_atrisk()
                await S.hub.broadcast_noc("atrisk", {**summary, "events": events})
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("feed flush failed: %r", exc)


async def app_metrics_loop() -> None:
    """metrics:app -> read by sp-ops into metrics:summary (e2e_p95_ms, ws_clients)."""
    while True:
        await asyncio.sleep(APP_METRICS_S)
        try:
            p95 = S.e2e.p95()
            mapping = {
                "ws_clients": S.hub.clients,
                "ws_noc_clients": len(S.hub.noc),
                "ws_viewer_clients": len(S.hub.viewers),
                "ws_messages_total": S.hub.messages_total,
                "e2e_samples": S.e2e.count,
                "updated_at": utc_iso_ms(),
            }
            pipe = S.redis.pipeline(transaction=False)
            if p95 is not None:
                mapping["e2e_p95_ms"] = p95
                mapping["e2e_last_ms"] = round(S.e2e.last_ms or 0.0, 1)
            else:
                pipe.hdel("metrics:app", "e2e_p95_ms", "e2e_last_ms")
            pipe.hset("metrics:app", mapping=mapping)
            await pipe.execute()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("metrics:app write failed: %r", exc)


@asynccontextmanager
async def lifespan(_: FastAPI):
    global S
    S = State()
    S.tasks = [asyncio.create_task(pubsub_loop(), name="pubsub"),
               asyncio.create_task(feed_loop(), name="feed"),
               asyncio.create_task(app_metrics_loop(), name="app-metrics")]
    yield
    for t in [*S.tasks, *S.bg]:
        t.cancel()
    for t in [*S.tasks, *S.bg]:
        with suppress(asyncio.CancelledError, Exception):
            await t
    await asyncio.to_thread(S.kafka.close)
    await S.http.aclose()
    await S.redis.aclose()


app = FastAPI(title="StreamPulse Backend API", version="1.1.0", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=CORS_ORIGINS, allow_credentials=False,
                   allow_methods=["GET", "POST"], allow_headers=["*"])


# ---------------------------------------------------------------- health & metrics
@app.get("/api/health")
@app.get("/health", include_in_schema=False)
async def health():
    async def redis_ok() -> bool:
        try:
            return bool(await S.redis.ping())
        except (RedisError, OSError):
            return False

    r_ok, k_ok, ml_ok = await asyncio.gather(redis_ok(), S.kafka.healthy(), recs.ml_scorer_healthy(S.http))
    return {"status": "ok" if r_ok and k_ok else "degraded", "redis": r_ok, "kafka": k_ok,
            "ml_scorer": ml_ok, "ws_clients": S.hub.clients, "server_ts": utc_iso_ms()}


@app.get("/api/metrics")
async def metrics():
    return await read_metrics()


# ---------------------------------------------------------------- NOC
@app.get("/api/noc/snapshot")
async def noc_snapshot():
    pipe = S.redis.pipeline(transaction=False)
    pipe.get("snap:qoe:cdn")
    pipe.get("snap:qoe:city")
    pipe.get("snap:viewers:content")
    cdn, cities, top = await pipe.execute()
    alerts, at_risk, metrics_, trending_ = await asyncio.gather(
        read_alerts(), read_atrisk(), read_metrics(), read_trending())
    return {
        "cdn": _loads(cdn) if cdn else [],
        "cities": _loads(cities) if cities else [],
        "top_content": _loads(top) if top else [],
        "alerts": alerts,
        "at_risk": at_risk,
        "metrics": metrics_,
        "trending": trending_,
        "actions": list(S.actions_recent),
        "commands": list(S.commands),
        "auto_switch": S.auto_switch,
        "cdn_nodes": list(S.nodes.values()),
        "demo": {"session_id": DEMO_SESSION_ID, "user_id": DEMO_USER_ID},
        "server_ts": utc_iso_ms(),
    }


@app.get("/api/trending")
async def trending():
    return await read_trending()


class SwitchBody(BaseModel):
    from_node: str
    to_node: str
    percent: int = Field(60, ge=1, le=100)


@app.post("/api/cdn/switch")
async def cdn_switch(body: SwitchBody):
    if S.nodes and (body.from_node not in S.nodes or body.to_node not in S.nodes):
        raise HTTPException(422, f"unknown cdn_node; expected one of {sorted(S.nodes)}")
    if body.from_node == body.to_node:
        raise HTTPException(422, "from_node and to_node must differ")
    try:
        return await issue_switch(body.from_node, body.to_node, body.percent, "noc")
    except (KafkaDeliveryError, BufferError) as exc:
        raise HTTPException(503, f"kafka produce failed: {exc}") from exc
    except asyncio.TimeoutError as exc:
        raise HTTPException(504, "kafka ack timed out") from exc


class AutoSwitchBody(BaseModel):
    enabled: bool
    percent: int | None = Field(None, ge=1, le=100)


@app.get("/api/cdn/auto-switch")
async def get_auto_switch():
    return S.auto_switch


@app.post("/api/cdn/auto-switch")
async def set_auto_switch(body: AutoSwitchBody):
    S.auto_switch = {"enabled": body.enabled,
                     "percent": body.percent or S.auto_switch["percent"],
                     "updated_at": utc_iso_ms()}
    if body.enabled:
        S.auto_handled.clear()
    await S.hub.broadcast_noc("auto_switch", S.auto_switch)
    if body.enabled:  # act on alerts that are already open
        for alert in await read_alerts():
            S.spawn(maybe_auto_switch(alert))
    return S.auto_switch


DemoAction = Literal["surge", "cdn-fault", "match-end", "reset", "inject-bad"]


@app.post("/api/demo/{action}")
async def demo(action: DemoAction, body: dict | None = Body(None)):
    try:
        resp = await S.http.post(f"{SIMULATOR_URL}/control/{action}", json=body, timeout=10.0)
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"simulator unreachable: {type(exc).__name__}") from exc
    result = _loads(resp.content)
    if resp.is_error:
        raise HTTPException(resp.status_code, result)
    return {"action": action, "result": result, "server_ts": utc_iso_ms()}


# ---------------------------------------------------------------- Insights (Gold)
@app.get("/api/insights/gold")
async def insights_gold(table: Literal["watch_time", "cdn_quality"] = "watch_time",
                        dt: str | None = Query(None, description="YYYY-MM-DD; omitted or 'latest' = newest"),
                        limit: int = Query(50, ge=1, le=1000)):
    try:
        result = await asyncio.to_thread(gold.read_gold, table, dt, limit)
    except gold.GoldError as exc:
        raise HTTPException(422, str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(404, str(exc)) from exc
    return {**result, "server_ts": utc_iso_ms()}


# ---------------------------------------------------------------- Viewer
@app.get("/api/viewer/session/{session_id}")
async def get_viewer_session(session_id: str):
    if not SESSION_ID_RE.match(session_id):
        raise HTTPException(422, "invalid session_id")
    return {**await viewer_session(session_id), "server_ts": utc_iso_ms()}


@app.get("/api/viewer/{user_id}/up-next")
async def get_up_next(user_id: str):
    if not USER_ID_RE.match(user_id):
        raise HTTPException(422, "invalid user_id")
    return {**await recs.up_next(S.http, S.redis, user_id), "server_ts": utc_iso_ms()}


class EngageBody(BaseModel):
    user_id: str = Field(pattern=r"^U-\d{1,8}$")
    content_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    action: Literal["like", "share", "watchlist", "search", "click_recommendation"]
    query_text: str | None = Field(None, max_length=200)

    @field_validator("query_text")
    @classmethod
    def _strip(cls, v: str | None) -> str | None:
        v = (v or "").strip()
        return v or None


async def _wake_after_engage(user_id: str) -> None:
    # Spark folds engagement into recent:{user_id} on a 2 s trigger; refresh twice after that.
    for delay in (2.5, 4.0):
        await asyncio.sleep(delay)
        S.hub.wake_user(user_id)


@app.post("/api/viewer/engage")
async def viewer_engage(body: EngageBody):
    if body.action == "search" and not body.query_text:
        raise HTTPException(422, "query_text is required when action = search")
    event = {
        "user_id": body.user_id,
        "content_id": body.content_id,
        "action": body.action,
        "query_text": body.query_text if body.action == "search" else None,
        "timestamp": utc_iso_ms(),
    }
    try:
        delivery = await S.kafka.produce(TOPIC_ENGAGEMENT, key=body.user_id, value=event)
    except (KafkaDeliveryError, BufferError) as exc:
        raise HTTPException(503, f"kafka produce failed: {exc}") from exc
    except asyncio.TimeoutError as exc:
        raise HTTPException(504, "kafka ack timed out") from exc
    S.spawn(_wake_after_engage(body.user_id))
    return {"event": event, "kafka": delivery}


# ---------------------------------------------------------------- WebSockets
async def _drain(ws: WebSocket) -> None:
    while True:
        await ws.receive_text()  # client pings are ignored; raises WebSocketDisconnect on close


@app.websocket("/ws/noc")
async def ws_noc(ws: WebSocket):
    await ws.accept()
    S.hub.noc.add(ws)
    try:
        await _drain(ws)
    except WebSocketDisconnect:
        pass
    finally:
        S.hub.noc.discard(ws)


@app.websocket("/ws/viewer/{session_id}")
async def ws_viewer(ws: WebSocket, session_id: str, user_id: str | None = None):
    if not SESSION_ID_RE.match(session_id) or (user_id and not USER_ID_RE.match(user_id)):
        await ws.close(code=1008)
        return
    await ws.accept()
    uid = user_id or (DEMO_USER_ID if session_id == DEMO_SESSION_ID else None)
    conn = ViewerConn(ws=ws, session_id=session_id, user_id=uid)
    S.hub.viewers.add(conn)

    async def ticker() -> None:
        last_q, last_q_at, last_items, last_up_at = None, 0.0, None, 0.0
        while True:
            woke = conn.wake.is_set()
            conn.wake.clear()
            now = time.monotonic()
            q = await viewer_session(session_id)
            q_key = (q["bitrate_kbps"], q["cdn_node"], q["status"], q["churn_score"])
            if q_key != last_q or now - last_q_at >= QUALITY_RESEND_S:
                if not await S.hub.send_one(ws, "quality", q):
                    return
                last_q, last_q_at = q_key, now
            if uid and (woke or last_items is None or now - last_up_at >= UP_NEXT_REFRESH_S):
                up = await recs.up_next(S.http, S.redis, uid)
                key = [(i["content_id"], i["score"]) for i in up["items"]]
                if key != last_items:
                    if not await S.hub.send_one(ws, "up_next", up):
                        return
                    last_items = key
                last_up_at = now
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(conn.wake.wait(), VIEWER_TICK_S)

    tasks = [asyncio.create_task(ticker()), asyncio.create_task(_drain(ws))]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for t in done:
            exc = None if t.cancelled() else t.exception()
            if exc and not isinstance(exc, WebSocketDisconnect):
                log.warning("viewer ws %s ended: %r", session_id, exc)
    finally:
        for t in tasks:
            t.cancel()
        S.hub.viewers.discard(conn)
        with suppress(Exception):
            await ws.close()

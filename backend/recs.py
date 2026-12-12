"""Up-next recommendations: HTTP call to the ML re-ranker (v1.1 override #7), titles from
Redis catalog:{content_id}. No cross-container Python imports."""

import logging
from urllib.parse import quote

import httpx
import orjson
import redis.asyncio as aioredis

from config import ML_SCORER_URL

log = logging.getLogger("backend.recs")
RERANK_TIMEOUT_S = 1.5
MAX_ITEMS = 10


def _extract_items(body) -> list[dict]:
    if isinstance(body, list):
        items = body
    elif isinstance(body, dict):
        items = body.get("items") or body.get("recommendations") or body.get("up_next") or []
    else:
        items = []
    return [i for i in items if isinstance(i, dict) and i.get("content_id")]


def _num(v) -> float | None:
    try:
        return round(float(v), 4)
    except (TypeError, ValueError):
        return None


async def _enrich(r: aioredis.Redis, items: list[dict]) -> list[dict]:
    pipe = r.pipeline(transaction=False)
    for it in items:
        pipe.hgetall(f"catalog:{it['content_id']}")
    catalog = await pipe.execute()
    out = []
    for it, cat in zip(items, catalog):
        cat = cat or {}
        out.append({
            "content_id": it["content_id"],
            "title": it.get("title") or cat.get("title"),
            "genre": it.get("genre") or cat.get("genre"),
            "language": it.get("language") or cat.get("language"),
            "score": _num(it.get("score")),
            "reason": it.get("reason"),
        })
    return out


async def up_next(http: httpx.AsyncClient, r: aioredis.Redis, user_id: str) -> dict:
    """Re-ranked top 10 from ml-scorer. If the re-ranker is unreachable, fall back to the raw
    ALS list in rec:{user_id} (clearly labelled) instead of inventing anything."""
    source, error, items = "ml-scorer", None, []
    try:
        resp = await http.get(f"{ML_SCORER_URL}/rerank/{quote(user_id)}", timeout=RERANK_TIMEOUT_S)
        resp.raise_for_status()
        items = _extract_items(resp.json())
    except (httpx.HTTPError, ValueError) as exc:
        error = f"ml-scorer unavailable: {type(exc).__name__}"
        log.debug("rerank failed for %s: %r", user_id, exc)

    if not items:
        raw = await r.get(f"rec:{user_id}")
        if raw:
            try:
                als = _extract_items(orjson.loads(raw))
            except orjson.JSONDecodeError:
                als = []
            als.sort(key=lambda i: _num(i.get("score")) or 0.0, reverse=True)
            items = [{**i, "reason": i.get("reason") or "From your viewing history (ALS)"} for i in als]
            if items:
                source = "als-fallback"

    if not items:
        source = "unavailable"
    return {
        "user_id": user_id,
        "items": await _enrich(r, items[:MAX_ITEMS]) if items else [],
        "source": source,
        "error": error if source != "ml-scorer" else None,
    }


async def ml_scorer_healthy(http: httpx.AsyncClient) -> bool:
    try:
        resp = await http.get(f"{ML_SCORER_URL}/health", timeout=1.0)
        return resp.is_success
    except httpx.HTTPError:
        return False

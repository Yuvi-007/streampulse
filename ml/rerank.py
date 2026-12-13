"""Session-aware re-ranking (PROJECT_RULES section 9), served over HTTP by scorer/app.py as
GET /rerank/{user_id} (v1.1 override #7). Pure functions: no I/O, no globals.

  final = norm(als_score) + 0.3 x genre_affinity_15m + 0.2 x language_match_15m
          + 0.1 x trending_boost - 1.0 x already_watched_today

Affinity weights over the last 15 min of recent:{user_id}: share 3, like 2, watchlist 2,
click_recommendation 1, search 1 (genre of the searched title).
"""

from __future__ import annotations

from collections import defaultdict

ACTION_WEIGHTS = {"share": 3.0, "like": 2.0, "watchlist": 2.0, "click_recommendation": 1.0, "search": 1.0}
ACTION_VERBS = {"share": "shared", "like": "liked", "watchlist": "saved", "click_recommendation": "opened",
                "search": "searched for"}
W_GENRE, W_LANGUAGE, W_TRENDING, W_WATCHED = 0.3, 0.2, 0.1, 1.0
RECENT_WINDOW_MS = 15 * 60 * 1000
GENRE_PLURALS = {"Comedy": "Comedies", "Drama": "Dramas", "Thriller": "Thrillers",
                 "Documentary": "Documentaries", "Romance": "Romance titles", "Action": "Action titles",
                 "Sci-Fi": "Sci-Fi titles", "Animation": "Animation titles", "Crime": "Crime titles",
                 "Sports": "Sports titles"}


def genres_of(meta: dict | None) -> list[str]:
    raw = (meta or {}).get("genre") or ""
    return [g for g in raw.split("|") if g]


def session_profile(recent: list[tuple[str, str, int]], catalog: dict[str, dict], now_ms: int) -> dict:
    """recent = [(content_id, action, ts_ms)] -> genre/language affinity of the last 15 minutes."""
    genre_w: dict[str, float] = defaultdict(float)
    genre_action: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    lang_w: dict[str, float] = defaultdict(float)
    total = 0.0
    for cid, action, ts in recent:
        w = ACTION_WEIGHTS.get(action)
        if not w or now_ms - ts > RECENT_WINDOW_MS:
            continue
        meta = catalog.get(cid) or {}
        for g in genres_of(meta):
            genre_w[g] += w
            genre_action[g][action] += w
        if meta.get("language"):
            lang_w[meta["language"]] += w
        total += w
    top_action = {g: max(acts, key=acts.get) for g, acts in genre_action.items()}
    return {"genre": dict(genre_w), "genre_action": top_action, "language": dict(lang_w), "total": total}


def rerank(candidates: list[dict], catalog: dict[str, dict], profile: dict, trending: dict[str, float],
           watched_today: set[str], top_k: int = 10) -> list[dict]:
    """candidates = [{content_id, score, source}] (ALS or popular). Returns top_k scored items with reasons."""
    if not candidates:
        return []
    scores = [float(c.get("score") or 0.0) for c in candidates]
    lo, hi = min(scores), max(scores)
    span = hi - lo
    max_genre = max(profile["genre"].values(), default=0.0)
    total = profile["total"]
    max_trend = max(trending.values(), default=0.0)

    out = []
    seen: set[str] = set()
    for cand, raw in zip(candidates, scores):
        cid = cand["content_id"]
        if cid in seen:
            continue
        seen.add(cid)
        meta = catalog.get(cid) or {}
        genres = genres_of(meta)
        als_norm = (raw - lo) / span if span > 0 else (1.0 if raw > 0 else 0.0)
        best_genre = max(genres, key=lambda g: profile["genre"].get(g, 0.0), default=None)
        genre_aff = profile["genre"].get(best_genre, 0.0) / max_genre if best_genre and max_genre else 0.0
        lang = meta.get("language")
        lang_match = profile["language"].get(lang, 0.0) / total if lang and total else 0.0
        trend = trending.get(cid, 0.0) / max_trend if max_trend > 0 else 0.0
        watched = 1.0 if cid in watched_today else 0.0
        final = als_norm + W_GENRE * genre_aff + W_LANGUAGE * lang_match + W_TRENDING * trend - W_WATCHED * watched

        boosts = {"genre": W_GENRE * genre_aff, "language": W_LANGUAGE * lang_match, "trending": W_TRENDING * trend}
        top_boost = max(boosts, key=boosts.get)
        if watched:
            reason = "You started this today"
        elif boosts[top_boost] <= 0:
            reason = (f"Popular in {lang}" if cand.get("source") == "popular" and lang
                      else "Picked for you from your viewing history")
        elif top_boost == "genre":
            verb = ACTION_VERBS.get(profile["genre_action"].get(best_genre, "like"), "liked")
            reason = f"Because you {verb} {GENRE_PLURALS.get(best_genre, best_genre)} in the last 15 min"
        elif top_boost == "language":
            reason = f"Because you've been exploring {lang} titles in the last 15 min"
        else:
            reason = "Trending in the last 10 min"

        out.append({
            "content_id": cid,
            "title": meta.get("title"),
            "genre": genres[0] if genres else None,
            "genres": genres,
            "language": lang,
            "score": round(final, 4),
            "reason": reason,
            "source": cand.get("source", "als"),
            "components": {"als_norm": round(als_norm, 4), "genre_affinity_15m": round(genre_aff, 4),
                           "language_match_15m": round(lang_match, 4), "trending_boost": round(trend, 4),
                           "already_watched_today": watched},
        })
    out.sort(key=lambda i: i["score"], reverse=True)
    return out[:top_k]

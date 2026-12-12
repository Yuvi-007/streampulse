"""Session engine shared by LIVE and HISTORY modes (PROJECT_RULES.md section 6).

Ground truth (so the churn model is learnable):
  quit probability per heartbeat = (0.002 + 0.6 * rebuffer_ratio_last_60s + 0.1 * [bitrate dropped >= 2x])
                                   * hidden per-session impatience
  Lowering bitrate below the session's starting rung cuts its buffering by ~70% while its node is degraded.
"""
from __future__ import annotations

import json
import logging
import random
import time
from collections import deque
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path

log = logging.getLogger("simulator.engine")

LADDER = (400, 800, 1500, 3000, 6000)
HEARTBEAT_S = 10
WINDOW_HEARTBEATS = 6  # 60 s of 10 s heartbeats
HEALTHY_BUFFER_RATE = 0.003  # well under the 0.01 "healthy node" bar used for suggested_target
DEGRADED_THRESHOLD = 0.01
LOWERED_BITRATE_RELIEF = 0.3  # ~70% less buffering after a step-down on a degraded node
MATCH_CONTENT_ID = "MATCH-FINAL-001"
MATCH_SHARE_LIVE = 0.85  # share of new sessions joining the live match while it is on
BASE_ENGAGEMENT_P = 0.10  # ~100 engagement/s per 10k sessions
POST_MATCH_ENGAGEMENT_P = 0.25

DEVICES = ("android", "ios", "web", "smart_tv")
DEVICE_WEIGHTS = (0.45, 0.15, 0.20, 0.20)
DEVICE_BUFFER_FACTOR = {"android": 1.15, "ios": 0.9, "web": 1.0, "smart_tv": 0.85}
DEVICE_START_BITRATE = {
    "android": (800, 1500, 3000),
    "ios": (1500, 3000),
    "web": (1500, 3000, 6000),
    "smart_tv": (3000, 6000),
}
BITRATE_BUFFER_FACTOR = {400: 0.6, 800: 0.7, 1500: 0.8, 3000: 1.0, 6000: 1.4}

# Viewer share per CDN node (sums to 1.0); PUN-01 is big enough for a visible Pune incident.
NODE_SPAWN_WEIGHTS = {
    "MUM-01": 0.13, "MUM-02": 0.13, "PUN-01": 0.10, "DEL-01": 0.14, "BLR-01": 0.12,
    "HYD-01": 0.09, "CHE-01": 0.08, "KOL-01": 0.08, "AHM-01": 0.07, "JAI-01": 0.06,
}

ENGAGEMENT_ACTIONS = ("like", "share", "watchlist", "search", "click_recommendation")
ENGAGEMENT_WEIGHTS = (0.30, 0.10, 0.20, 0.15, 0.25)
FALLBACK_GENRES = ("Action", "Comedy", "Drama", "Thriller", "Romance", "Sci-Fi", "Documentary", "Animation", "Crime", "Sports")


@lru_cache(maxsize=8)
def _second_prefix(epoch_s: int) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(epoch_s))


def iso_ms(epoch: float) -> str:
    """UTC ISO-8601 with milliseconds, e.g. 2026-12-13T09:15:02.123Z."""
    s, ms = divmod(int(epoch * 1000), 1000)
    return f"{_second_prefix(s)}.{ms:03d}Z"


def now_iso() -> str:
    return iso_ms(time.time())


# --------------------------------------------------------------------------- reference data

@dataclass
class Reference:
    nodes: dict[str, dict]
    demo: dict
    content_ids: list[str]
    genres: dict[str, str]
    user_ids: list[str]
    source: str = "fallback"


def _read_parquet_column(path: Path, columns: list[str]) -> dict[str, list] | None:
    if not path.exists():
        return None
    try:
        import pyarrow.parquet as pq

        available = set(pq.read_schema(path).names)
        wanted = [c for c in columns if c in available]
        if not wanted:
            return None
        table = pq.read_table(path, columns=wanted)
        return {c: table.column(c).to_pylist() for c in wanted}
    except Exception as exc:  # unreadable reference file -> fall back to mock IDs
        log.warning("could not read %s: %s", path, exc)
        return None


def load_reference(contracts_dir: Path, reference_dir: Path, demo_user_id: str) -> Reference:
    cities = json.loads((contracts_dir / "cities.json").read_text(encoding="utf-8"))
    nodes = {n["cdn_node"]: n for n in cities["cdn_nodes"]}
    demo = dict(cities["demo_pinned_viewer"])

    source = "reference"
    catalogue = _read_parquet_column(reference_dir / "catalogue.parquet", ["content_id", "genre"])
    if catalogue and "content_id" in catalogue:
        content_ids = [c for c in catalogue["content_id"] if c and c != MATCH_CONTENT_ID]
        raw_genres = catalogue.get("genre") or [None] * len(catalogue["content_id"])
        genres = {c: str(g).split("|")[0] for c, g in zip(catalogue["content_id"], raw_genres) if c and g}
    else:
        source = "fallback"
        content_ids = [f"T-{i:05d}" for i in range(1, 5001)]
        genres = {c: FALLBACK_GENRES[i % len(FALLBACK_GENRES)] for i, c in enumerate(content_ids)}

    users = _read_parquet_column(reference_dir / "users.parquet", ["user_id"])
    if users and "user_id" in users:
        user_ids = [u for u in users["user_id"] if u and u != demo_user_id]
    else:
        source = "fallback"
        user_ids = [f"U-{i:05d}" for i in range(1, 50001) if f"U-{i:05d}" != demo_user_id]

    if not content_ids or not user_ids:
        raise RuntimeError("reference data is empty")
    log.info("reference loaded (%s): %d titles, %d users, %d nodes", source, len(content_ids), len(user_ids), len(nodes))
    return Reference(nodes=nodes, demo=demo, content_ids=content_ids, genres=genres, user_ids=user_ids, source=source)


# --------------------------------------------------------------------------- sessions

@dataclass(slots=True)
class Session:
    session_id: str
    user_id: str
    content_id: str
    cdn_node: str
    city: str
    device: str
    bitrate: int
    start_bitrate: int
    impatience: float
    started_at: float
    pinned: bool = False
    hb_count: int = 0
    drops: int = 0
    buffering: bool = False
    bitrate_changed: bool = False
    restart: bool = False
    retiring: bool = False
    alive: bool = True
    clean_streak: int = 0
    buffer_hist: deque = field(default_factory=lambda: deque(maxlen=WINDOW_HEARTBEATS))

    def rebuffer_ratio_60s(self) -> float:
        if not self.buffer_hist:
            return 0.0
        return sum(self.buffer_hist) / (len(self.buffer_hist) * HEARTBEAT_S * 1000)


class Engine:
    """Pure session physics: no I/O, so LIVE and HISTORY share identical behaviour."""

    def __init__(self, ref: Reference, rng: random.Random):
        self.ref = ref
        self.rng = rng
        self._seq = 0
        self._popular = ref.content_ids[: max(50, len(ref.content_ids) // 10)]
        self.reset_scenario()

    # ---- scenario state
    def reset_scenario(self) -> None:
        self.node_rate: dict[str, float] = {n: HEALTHY_BUFFER_RATE for n in self.ref.nodes}
        self.spawn_weights: dict[str, float] = {n: NODE_SPAWN_WEIGHTS.get(n, 0.05) for n in self.ref.nodes}
        self.match_live = True
        self.engagement_p = BASE_ENGAGEMENT_P

    def faults(self) -> dict[str, float]:
        return {n: r for n, r in self.node_rate.items() if r > HEALTHY_BUFFER_RATE}

    def set_fault(self, node: str, buffer_rate: float) -> None:
        self.node_rate[node] = max(HEALTHY_BUFFER_RATE, buffer_rate)

    def clear_fault(self, node: str | None = None) -> None:
        for n in ([node] if node else list(self.node_rate)):
            self.node_rate[n] = HEALTHY_BUFFER_RATE

    # ---- picking IDs
    def _pick_title(self) -> str:
        # Power-law popularity: most plays land on a small head of the catalogue.
        ids = self.ref.content_ids
        return ids[int(len(ids) * self.rng.random() ** 3)]

    def _pick_node(self) -> str:
        nodes = list(self.spawn_weights)
        return self.rng.choices(nodes, weights=[self.spawn_weights[n] for n in nodes])[0]

    def new_session(self, now: float) -> Session:
        self._seq += 1
        node = self._pick_node()
        device = self.rng.choices(DEVICES, weights=DEVICE_WEIGHTS)[0]
        bitrate = self.rng.choice(DEVICE_START_BITRATE[device])
        content = MATCH_CONTENT_ID if self.match_live and self.rng.random() < MATCH_SHARE_LIVE else self._pick_title()
        return Session(
            session_id=f"S-{self._seq:06d}",
            user_id=self.rng.choice(self.ref.user_ids),
            content_id=content,
            cdn_node=node,
            city=self.ref.nodes[node]["city"],
            device=device,
            bitrate=bitrate,
            start_bitrate=bitrate,
            impatience=self.rng.uniform(0.5, 1.5),
            started_at=now,
        )

    def demo_session(self, now: float, session_id: str, user_id: str) -> Session:
        demo = self.ref.demo
        device = demo.get("device", "web")
        return Session(
            session_id=session_id,
            user_id=user_id,
            content_id=demo.get("content_id", MATCH_CONTENT_ID) if self.match_live else self._pick_title(),
            cdn_node=demo["cdn_node"],
            city=demo["city"],
            device=device,
            bitrate=3000,
            start_bitrate=3000,
            impatience=1.0,
            started_at=now,
            pinned=True,
        )

    # ---- one 10 s heartbeat
    def step(self, s: Session, now: float) -> dict:
        rng = self.rng
        rate = self.node_rate.get(s.cdn_node, HEALTHY_BUFFER_RATE)
        degraded = rate > DEGRADED_THRESHOLD

        eff = rate * DEVICE_BUFFER_FACTOR[s.device] * BITRATE_BUFFER_FACTOR[s.bitrate]
        if degraded and s.bitrate < s.start_bitrate:
            eff *= LOWERED_BITRATE_RELIEF
        p_event = min(0.9, eff * 6 + 0.01)
        buffering_ms = 0
        if rng.random() < p_event:
            buffering_ms = min(10_000, int(rng.expovariate(p_event / (eff * 10_000))))
        s.buffer_hist.append(buffering_ms)
        r60 = s.rebuffer_ratio_60s()

        # Player ABR: only reacts to severe buffering, so the ML scorer's step-down is what saves sessions.
        idx = LADDER.index(s.bitrate)
        if r60 > 0.15 and idx > 0 and rng.random() < 0.15:
            s.bitrate = LADDER[idx - 1]
            s.drops += 1
            s.bitrate_changed = True
        s.clean_streak = s.clean_streak + 1 if buffering_ms == 0 else 0
        if not degraded and s.clean_streak >= 6 and s.bitrate < s.start_bitrate and rng.random() < 0.05:
            s.bitrate = LADDER[idx + 1]
            s.bitrate_changed = True

        dropped = int(rng.expovariate(1.0 / (0.5 + buffering_ms / 500 + s.bitrate / 3000)))

        quit_now = False
        if not s.pinned:
            if s.retiring:
                quit_now = True
            elif not self.match_live and s.content_id == MATCH_CONTENT_ID and rng.random() < 0.35:
                quit_now = True
            else:
                p_quit = (0.002 + 0.6 * r60 + (0.1 if s.drops >= 2 else 0.0)) * s.impatience
                quit_now = rng.random() < p_quit

        if s.hb_count == 0 or s.restart:
            event = "start"
            s.restart = False
        elif quit_now:
            event = "stop"
            s.alive = False
        elif s.bitrate_changed:
            event = "bitrate_change"
        elif buffering_ms > 0 and not s.buffering:
            event = "buffer_start"
        elif buffering_ms == 0 and s.buffering:
            event = "buffer_end"
        else:
            event = "heartbeat"
        s.bitrate_changed = False
        s.buffering = buffering_ms > 0
        s.hb_count += 1

        return {
            "session_id": s.session_id,
            "user_id": s.user_id,
            "content_id": s.content_id,
            "cdn_node": s.cdn_node,
            "city": s.city,
            "device": s.device,
            "bitrate_kbps": s.bitrate,
            "buffering_ms": buffering_ms,
            "dropped_frames": dropped,
            "event": event,
            "timestamp": iso_ms(now),
        }

    def maybe_engagement(self, s: Session, now: float) -> dict | None:
        if self.rng.random() >= self.engagement_p:
            return None
        action = self.rng.choices(ENGAGEMENT_ACTIONS, weights=ENGAGEMENT_WEIGHTS)[0]
        query_text = None
        if action in ("like", "share") and self.rng.random() < 0.6:
            content = s.content_id
        else:
            content = self._pick_title()
        if action == "search":
            genre = self.ref.genres.get(content) or self.rng.choice(FALLBACK_GENRES)
            query_text = self.rng.choice((genre.lower(), f"{genre.lower()} movies", "cricket highlights", f"best {genre.lower()}"))
        return {
            "user_id": s.user_id,
            "content_id": content,
            "action": action,
            "query_text": query_text,
            "timestamp": iso_ms(now),
        }

    # ---- external effects
    def apply_lower_bitrate(self, s: Session, to_kbps: int | None) -> bool:
        idx = LADDER.index(s.bitrate)
        if to_kbps in LADDER and to_kbps < s.bitrate:
            target = to_kbps
        elif idx > 0:
            target = LADDER[idx - 1]
        else:
            return False
        s.bitrate = target
        s.drops += 1
        s.bitrate_changed = True
        return True

    def shift_traffic(self, sessions, from_node: str, to_node: str, percent: float) -> int:
        frac = max(0.0, min(100.0, percent)) / 100.0
        moved = 0
        for s in sessions:
            if s.cdn_node == from_node and not s.pinned and s.alive and self.rng.random() < frac:
                s.cdn_node = to_node
                s.city = self.ref.nodes[to_node]["city"]
                moved += 1
        # New viewers are steered away from the drained node too.
        shifted = self.spawn_weights[from_node] * frac
        self.spawn_weights[from_node] -= shifted
        self.spawn_weights[to_node] += shifted
        return moved

    def end_match(self) -> None:
        self.match_live = False
        self.engagement_p = POST_MATCH_ENGAGEMENT_P

    def next_title_for(self, s: Session) -> None:
        s.content_id = self.rng.choice(self._popular)
        s.restart = True

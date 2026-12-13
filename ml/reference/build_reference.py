"""A-1: build reference data for the whole pipeline.

Outputs (all .gitignored, shared via Drive/LAN, never Git):
  /data/reference/catalogue.parquet      5,000 titles + the live match row MATCH-FINAL-001
  /data/reference/users.parquet          50,000 users (U-00001 .. U-50000)
  /data/history/viewing_history/         30 days: user_id, content_id, watch_minutes, started_at, city, device, dt

IDs match the simulator's ID space (T-00001..T-05000, U-00001..U-50000) and the genre names its
fallback uses, so live events, ALS recs and catalog:* lookups all line up.
If MovieLens `movies.csv` exists under /data/raw/, its titles and genres are used for the catalogue;
otherwise titles are synthesised. Faker (en_IN) provides names and cast. Deterministic (seed 42).

Run:  python -m reference.build_reference [--force]      (inside the ml-scorer image, cwd /app)
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common import (CATALOGUE_PATH, CONTRACTS_DIR, DATA_DIR, DEMO_USER_ID, MATCH_CONTENT_ID,  # noqa: E402
                    REFERENCE_DIR, USERS_PATH, VIEWING_HISTORY_DIR, iso_ms, utc_now_iso)

log = logging.getLogger("ml.reference.build")

SEED = 42
N_TITLES = 5000
N_USERS = 50000
HISTORY_DAYS = 30

GENRES = ["Action", "Comedy", "Drama", "Thriller", "Romance", "Sci-Fi", "Documentary", "Animation", "Crime", "Sports"]
LANGUAGES = {"Hindi": .28, "English": .24, "Tamil": .09, "Telugu": .09, "Marathi": .07, "Bengali": .07,
             "Kannada": .05, "Malayalam": .04, "Gujarati": .04, "Punjabi": .03}
CITY_LANGUAGES = {
    "Mumbai": {"Hindi": .40, "Marathi": .35, "English": .25},
    "Pune": {"Marathi": .40, "Hindi": .35, "English": .25},
    "Delhi": {"Hindi": .70, "English": .20, "Punjabi": .10},
    "Jaipur": {"Hindi": .75, "English": .15, "Punjabi": .10},
    "Bengaluru": {"Kannada": .35, "English": .35, "Hindi": .20, "Tamil": .10},
    "Hyderabad": {"Telugu": .55, "English": .25, "Hindi": .20},
    "Chennai": {"Tamil": .65, "English": .25, "Telugu": .10},
    "Kolkata": {"Bengali": .60, "Hindi": .20, "English": .20},
    "Ahmedabad": {"Gujarati": .50, "Hindi": .35, "English": .15},
}
DEVICES = {"android": .45, "web": .20, "smart_tv": .20, "ios": .15}

_ADJ = ["Silent", "Last", "Broken", "Golden", "Hidden", "Midnight", "Crimson", "Lost", "Final", "Burning", "Distant",
        "Secret", "Wild", "Electric", "Fallen", "Restless", "Hollow", "Shattered", "Endless", "Forgotten", "Rising",
        "Velvet", "Iron", "Paper", "Monsoon", "Northern", "Quiet", "Savage", "Little", "Brave"]
_NOUN = ["Monsoon", "Kingdom", "Highway", "Echo", "Harbour", "Signal", "Empire", "Promise", "Frontier", "Mirror",
         "Station", "Horizon", "Riddle", "Season", "Garden", "Circuit", "Verdict", "Orbit", "Lantern", "Raga",
         "Express", "Gambit", "Saga", "Monarch", "Tide", "Bazaar", "Compass", "Shadow", "Wicket", "League"]
_PLACES = ["Mumbai", "Pune", "Delhi", "Goa", "Chennai", "Kolkata", "Jaipur", "Mysore", "Ladakh", "Kochi", "Shimla"]
_GENRE_DURATION = {"Documentary": (40, 110), "Sports": (45, 180), "Animation": (80, 120)}


def _synth_titles(rng: np.random.Generator, n: int) -> list[str]:
    patterns = [
        lambda: f"The {rng.choice(_ADJ)} {rng.choice(_NOUN)}",
        lambda: f"{rng.choice(_ADJ)} {rng.choice(_NOUN)}",
        lambda: f"{rng.choice(_NOUN)} of {rng.choice(_PLACES)}",
        lambda: f"A {rng.choice(_ADJ)} Night in {rng.choice(_PLACES)}",
        lambda: f"{rng.choice(_PLACES)} {rng.choice(_NOUN)}",
        lambda: f"The {rng.choice(_ADJ)} {rng.choice(_NOUN)} of {rng.choice(_PLACES)}",
        lambda: f"{rng.choice(_ADJ)} {rng.choice(_NOUN)}: Season {int(rng.integers(1, 4))}",
        lambda: f"Return to {rng.choice(_PLACES)}",
        lambda: f"{rng.choice(_NOUN)}s of the {rng.choice(_ADJ)} {rng.choice(_NOUN)}",
    ]
    seen: dict[str, int] = {}
    out = []
    for _ in range(n):
        for _attempt in range(30):  # prefer a fresh title; suffix only if the space is exhausted
            t = str(patterns[int(rng.integers(len(patterns)))]())
            if t not in seen:
                break
        k = seen.get(t, 0) + 1
        seen[t] = k
        out.append(t if k == 1 else f"{t} {['', '', 'II', 'III', 'IV', 'V'][k] if k < 6 else k}")
    return out


def _movielens_titles(n: int) -> tuple[list[str], list[str]] | None:
    raw = DATA_DIR / "raw"
    hits = sorted(raw.glob("**/movies.csv")) if raw.exists() else []
    if not hits:
        return None
    try:
        movies = pd.read_csv(hits[0]).head(n)
    except Exception as exc:  # malformed download -> synthesise instead
        log.warning("could not read %s (%s); synthesising titles", hits[0], exc)
        return None
    if len(movies) < n:
        return None
    return movies["title"].astype(str).tolist(), movies["genres"].astype(str).tolist()


def _cities() -> list[str]:
    path = CONTRACTS_DIR / "cities.json"
    try:
        nodes = json.loads(path.read_text(encoding="utf-8"))["cdn_nodes"]
        cities = sorted({n["city"] for n in nodes})
        if cities:
            return cities
    except (OSError, KeyError, ValueError):
        log.warning("contracts/cities.json not readable at %s; using built-in city list", path)
    return sorted(CITY_LANGUAGES)


def build_catalogue(rng: np.random.Generator, faker) -> pd.DataFrame:
    ids = [f"T-{i:05d}" for i in range(1, N_TITLES + 1)]
    langs = rng.choice(list(LANGUAGES), size=N_TITLES, p=list(LANGUAGES.values()))
    ml = _movielens_titles(N_TITLES)
    if ml:
        titles, genres = ml
        source = "movielens+faker"
    else:
        titles = _synth_titles(rng, N_TITLES)
        primary = rng.choice(GENRES, size=N_TITLES)
        genres = []
        for g in primary:
            extra = rng.choice([x for x in GENRES if x != g], size=int(rng.integers(0, 3)), replace=False)
            genres.append("|".join([g, *extra]))
        source = "synthetic+faker"
    years = rng.integers(1995, 2027, size=N_TITLES)
    durations = []
    for g in genres:
        lo, hi = _GENRE_DURATION.get(g.split("|")[0], (85, 165))
        durations.append(int(rng.integers(lo, hi)))
    # Power-law popularity over a random permutation of ranks.
    ranks = rng.permutation(N_TITLES) + 1
    popularity = np.round(1.0 / ranks ** 0.8, 6)
    cast = [", ".join(faker.name() for _ in range(3)) for _ in range(N_TITLES)]
    df = pd.DataFrame({"content_id": ids, "title": titles, "genre": genres, "language": langs, "cast": cast,
                       "year": years.astype("int32"), "duration_min": np.array(durations, dtype="int32"),
                       "popularity": popularity, "kind": "title"})
    match = pd.DataFrame([{"content_id": MATCH_CONTENT_ID, "title": "Cricket World Final: Live",
                           "genre": "Sports", "language": "English",
                           "cast": "Live match coverage, multi-language commentary", "year": 2026,
                           "duration_min": 480, "popularity": 1.0, "kind": "live"}])
    df = pd.concat([match, df], ignore_index=True)
    df.attrs["source"] = source
    return df


def build_users(rng: np.random.Generator, faker) -> pd.DataFrame:
    cities = _cities()
    ids = [f"U-{i:05d}" for i in range(1, N_USERS + 1)]
    user_city = rng.choice(cities, size=N_USERS)
    user_city[ids.index(DEMO_USER_ID)] = "Pune"  # pinned demo viewer (v1.1 override #9)
    lang = []
    for c in user_city:
        weights = CITY_LANGUAGES.get(c, {"Hindi": .6, "English": .4})
        lang.append(rng.choice(list(weights), p=list(weights.values())))
    fav = [ "|".join(rng.choice(GENRES, size=2, replace=False)) for _ in range(N_USERS)]
    device = rng.choice(list(DEVICES), size=N_USERS, p=list(DEVICES.values()))
    signup = datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp() + rng.integers(0, 700 * 86400, size=N_USERS)
    return pd.DataFrame({
        "user_id": ids,
        "name": [faker.name() for _ in range(N_USERS)],
        "city": user_city,
        "preferred_language": lang,
        "favorite_genres": fav,
        "age": rng.integers(16, 66, size=N_USERS).astype("int32"),
        "primary_device": device,
        "signup_at": [iso_ms(float(s)) for s in signup],
    })


def build_viewing_history(rng: np.random.Generator, catalogue: pd.DataFrame, users: pd.DataFrame) -> pd.DataFrame:
    titles = catalogue[catalogue["kind"] == "title"].reset_index(drop=True)
    t_pop = titles["popularity"].to_numpy()
    t_primary = titles["genre"].str.split("|").str[0].to_numpy()
    t_lang = titles["language"].to_numpy()
    t_dur = titles["duration_min"].to_numpy()

    # Views per user: log-normal activity, demo viewer guaranteed active.
    counts = np.clip(rng.lognormal(np.log(10), 0.8, size=len(users)).astype(int), 1, 90)
    counts[users.index[users["user_id"] == DEMO_USER_ID][0]] = 60
    u_idx = np.repeat(np.arange(len(users)), counts)
    n = len(u_idx)

    fav = users["favorite_genres"].str.split("|").to_numpy()
    u_lang = users["preferred_language"].to_numpy()
    mode = rng.choice(3, size=n, p=[.55, .25, .20])  # 0 favourite genre, 1 own language, 2 global
    pick_fav = rng.integers(0, 2, size=n)
    keys = np.empty(n, dtype=object)
    for i in range(n):
        u = u_idx[i]
        if mode[i] == 0:
            keys[i] = ("g", fav[u][pick_fav[i]])
        elif mode[i] == 1:
            keys[i] = ("l", u_lang[u])
        else:
            keys[i] = ("all", None)

    item = np.empty(n, dtype=np.int64)
    key_series = pd.Series(keys)
    for key, rows in key_series.groupby(key_series).groups.items():
        kind, val = key
        if kind == "g":
            pool = np.flatnonzero(t_primary == val)
        elif kind == "l":
            pool = np.flatnonzero(t_lang == val)
        else:
            pool = np.arange(len(titles))
        if len(pool) == 0:
            pool = np.arange(len(titles))
        w = t_pop[pool] / t_pop[pool].sum()
        item[np.asarray(rows)] = rng.choice(pool, size=len(rows), p=w)

    end = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    start = end - timedelta(days=HISTORY_DAYS)
    started = start.timestamp() + rng.random(n) * HISTORY_DAYS * 86400
    watch = np.round(t_dur[item] * rng.beta(2.0, 1.4, size=n), 1).clip(1.0)
    # Usually the user's own city/device, sometimes travelling or on another screen.
    city = users["city"].to_numpy()[u_idx]
    device = users["primary_device"].to_numpy()[u_idx]
    swap = rng.random(n) < 0.15
    device = np.where(swap, rng.choice(list(DEVICES), size=n, p=list(DEVICES.values())), device)

    df = pd.DataFrame({
        "user_id": users["user_id"].to_numpy()[u_idx],
        "content_id": titles["content_id"].to_numpy()[item],
        "watch_minutes": watch,
        "started_at": [iso_ms(float(s)) for s in started],
        "city": city,
        "device": device,
    })
    df["dt"] = df["started_at"].str.slice(0, 10)
    return df.sort_values("started_at", kind="stable").reset_index(drop=True)


def reference_exists() -> bool:
    return CATALOGUE_PATH.exists() and USERS_PATH.exists() and any(VIEWING_HISTORY_DIR.glob("*.parquet"))


def build(force: bool = False) -> dict:
    if reference_exists() and not force:
        log.info("reference data already present in %s (use --force to rebuild)", REFERENCE_DIR)
        return {"skipped": True}
    from faker import Faker

    t0 = time.time()
    rng = np.random.default_rng(SEED)
    faker = Faker("en_IN")
    Faker.seed(SEED)

    catalogue = build_catalogue(rng, faker)
    users = build_users(rng, faker)
    history = build_viewing_history(rng, catalogue, users)

    REFERENCE_DIR.mkdir(parents=True, exist_ok=True)
    VIEWING_HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    for old in VIEWING_HISTORY_DIR.glob("*.parquet"):
        old.unlink()
    catalogue.to_parquet(CATALOGUE_PATH, index=False)
    users.to_parquet(USERS_PATH, index=False)
    history.to_parquet(VIEWING_HISTORY_DIR / "part-00000.parquet", index=False)

    manifest = {
        "catalogue_rows": int(len(catalogue)),
        "users_rows": int(len(users)),
        "viewing_history_rows": int(len(history)),
        "history_window": [history["started_at"].min(), history["started_at"].max()],
        "catalogue_source": catalogue.attrs.get("source"),
        "seed": SEED,
        "generated_at": utc_now_iso(),
        "generation_seconds": round(time.time() - t0, 1),
    }
    (REFERENCE_DIR / "_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    log.info("reference built: %s", manifest)
    return manifest


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--force", action="store_true", help="rebuild even if the files already exist")
    print(json.dumps(build(force=ap.parse_args().force), indent=2))


if __name__ == "__main__":
    main()

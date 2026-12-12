## v1.1 ACTIVE OVERRIDES (TAKE PRIORITY OVER EVERYTHING BELOW)

1. **Kafka 4.1.2 + KRaft Config:** Keep `apache/kafka:4.1.2`, `apache/spark:3.5.7-scala2.12-java17-python3-ubuntu`, and `redis:8.2-alpine`. Put cluster-wide settings in `ingestion/kafka/kafka.env`, override `KAFKA_NODE_ID` (1, 2, 3) and `KAFKA_ADVERTISED_LISTENERS` per broker in `infra/docker-compose.yml`, and set `--config min.insync.replicas=2` explicitly on every topic in `create_topics.sh`.
2. **Spark Dockerfile:** Install BOTH `redis` and `confluent-kafka` inside `spark/Dockerfile`.
3. **Split Spark QoE Queries:** Split `q_qoe_windows` into two queries with separate checkpoints: `q_qoe_cdn_city` (`groupBy(window, cdn_node, city)` -> `snap:qoe:cdn`, `snap:qoe:city`) and `q_viewers_content` (`groupBy(window, content_id)` -> `snap:viewers:content`).
4. **Spark Stream Resources:** Run `spark-stream` with `local[6]` and `3g` driver RAM on the 16 GB demo laptop to sustain 5,000 events/s cleanly.
5. **Alert Keying (Node + City):** Key Redis hash `alerts:active` by `{scope}:{target}` (e.g., `cdn_node:PUN-01`, `city:Pune`) so city alerts never overwrite node alerts.
6. **Redis Pub/Sub Wiring:** Surabhi publishes `ch:qoe` and `ch:alerts`; Atharv publishes `ch:actions` and `ch:atrisk`; Rohit's backend subscribes to Redis Pub/Sub ONLY (no Kafka consumer inside FastAPI; backend only produces to Kafka `cdn_commands` and `engagement_event`).
7. **Re-Ranker HTTP Route:** Expose Atharv's re-ranker as `GET http://ml-scorer:8002/rerank/{user_id}` instead of cross-container Python imports from `ml/rerank.py`.
8. **Fast ALS Precompute:** Train Spark ALS with `rank=16, maxIter=8` and load Top-50 into Redis for active users (5,000-10,000 users, ALWAYS including `U-00001`), falling back to `rec:popular:{language}` for others.
9. **Pinned Demo Viewer:** Pin `S-DEMO-001` / `U-00001` permanently to `cdn_node="PUN-01"`, `city="Pune"` in Vaishnavi's simulator and guarantee `U-00001` exists in Atharv's Redis ALS recs. Default `/viewer` to `S-DEMO-001` / `U-00001`.
10. **Viewer Interactive Engagement:** Add `POST /api/viewer/engage` (`{user_id, content_id, action, query_text}`) in Rohit's backend producing directly to Kafka `engagement_event`, wired to Like / Watchlist / Search buttons on `/viewer`.
11. **Data Handoff & History Size:** Cap `SIM_MODE=HISTORY` at 250K-300K labeled rows (~45 s generation). Transfer `.gitignore`d Parquet/model files (`data/reference/`, `data/history/`, `data/models/`) via shared Google Drive / LAN / USB, never Git.
12. **Latency, Ops & Gold Date Fix:** Compute `e2e_p95_ms` using `batch_max_event_ts` (or 1 s trigger during soak); `ops/` reads `hot_writes_ps` directly from Redis `INFO stats` (`instantaneous_ops_per_sec`); mount `./data:/data:ro` on `backend` (with `duckdb`/`pyarrow`) and default `/api/insights/gold` to `dt=latest` when `dt` is omitted.
13. **Metrics Chart & Auto-Switch:** Add one compact 60-second Recharts line chart (`events/s`, `consumer_lag`, `e2e_p95_ms`) under the `/noc` KPI row; keep optional Auto-Switch toggle inside Rohit's backend (cuttable per cut list).
14. **Chaos Reset & LF Hygiene:** `scripts/reset_demo.sh` pauses the simulator and resets live counters cleanly (or `chaos_kill_broker.sh` compares `delta_produced` vs `delta_processed` over the drill window); enforce LF line endings via `.gitattributes`.

---

# STREAMPULSE — MASTER TECHNICAL SPEC & TEAM POLICY

**Project:** StreamPulse (PS4) — Live OTT Streaming Platform · C-DAC PGCP-BDA Real-Time Big Data Hackathon
**Build window:** ONE phase — **6 hours** from kick-off to our own code freeze (the portal gives 36 h; hours 6–36 are buffer for soak tests, fixes and rehearsal) · **Team:** 5 members (Prasad Dahibaokar absent; the portal's 6 roles are merged into 5)
**Version:** v1.0 (12 Dec 2026)

> **Rule #0:** This document is the Single Source of Truth. It is mirrored in the repo root as `PROJECT_RULES.md`. Any change to a topic, field, Redis key, port, API route, folder or image tag needs a GitHub Issue approved by the Team Lead **before** anyone edits code. During the build the Lead (Yuvraj) answers such Issues within 5 minutes.

---

## 0. THE BRIEF (from the Saarthi360 Hack page — do not change)

**Scenario:** We are the data-platform team at StreamPulse, streaming a live cricket final to millions. Buffering must be spotted and fixed region by region during the match, and every viewer must be shown what to watch next the moment it ends.

**Live streams we simulate**
- `player_heartbeat`: session_id, user_id, content_id, cdn_node, city, device, bitrate_kbps, buffering_ms, dropped_frames, event, timestamp — every 10 s per session
- `engagement_event`: user_id, content_id, action (like / share / watchlist / search / click_recommendation), query_text, timestamp

**Reference (batch) data:** content catalogue (5,000 titles with genre, language, cast), 50,000 user profiles, 30 days of viewing history.
**Datasets:** MovieLens (GroupLens) for real ratings and genres; Faker (Python) for names and IDs. The live data in the demo MUST come from our own simulator.

**What to build (portal wording)**
1. Stream ETL: live viewers per content, city and CDN node; rebuffering ratio and average bitrate in 1-minute windows
2. QoE alerting: flag a CDN node or city above 2% rebuffering and suggest moving traffic
3. AI (real time): in-session churn model that triggers a lower-bitrate switch
4. AI (batch): recommendation model on viewing history; top 10 per user in the hot store
5. Session-aware re-ranking using the last 15 minutes of activity
6. Batch ETL: daily Gold tables — watch-time by title, language and city; quality by CDN node
7. Frontend: viewer app (player with quality badge, "up next") + NOC dashboard (viewers map, CDN health, QoE alerts)

**Stretch (+5):** live trending rail — titles whose plays rise fastest in the last 10 minutes.
**Demo story:** a last-over finish sends viewers up 5x; one CDN node in Pune starts buffering; judges see the alert, the traffic switch and at-risk sessions recover.

**Targets (same for every team):** 5,000 events/s combined for 10 minutes · end-to-end p95 < 3 s (event → screen) · AI scoring p95 < 500 ms · kill one Kafka broker or stream worker live with no data lost · metrics panel showing events/s, consumer lag, latency.

**Ground rules:** (1) runs end to end live: simulator → ingestion → processing → storage → AI → frontend; (2) hard-coded or pre-recorded dashboards score zero on real-time criteria; (3) pre-trained models and open datasets are allowed for training, but the model must be served inside the pipeline; (4) no code before the start except boilerplate (Docker files, skeletons); (5) every member explains the layer they own when judges ask.

**Rubric (/100 + 5):** Real-time pipeline 20 · AI integration 20 · Scale & resilience 15 · Frontend & UX 15 · Batch ETL & data quality 10 · Architecture & design 10 · Code quality & teamwork 10 · Stretch 5. 60 of the 100 marks need the live demo to work.

**Portal mechanics**
- Portal steps = layers L1–L7 (Simulator, Ingestion, Stream ETL, Batch ETL, Storage, AI, Frontend) + Checkpoints 1–3 + Final.
- Any member may submit proof for a step. The AI checks it against our GitHub repo: 5 AI checks per step, 3 minutes apart. Mentors can verify any step.
- Telemetry beacon (lead creates the key, shown once) posts our metrics every 10 s. Steps tick themselves automatically, e.g. 100+ events/s from the simulator for 1 minute, or 1,000 events/s end to end for 5 minutes.
- AI pre-score caps: Pipeline marks need L1–L3 + L5; AI needs L6; Scale needs Checkpoint 3 / Final; Batch needs L4; Frontend needs L7.
- Final submission: one member submits for the team: GitHub repo (required), demo video 2–3 min, 5-slide pitch, architecture diagram, notes for judges, stretch checkbox. Max 3 versions; the last one is judged.
- Demo at code freeze: 10 minutes + 5 minutes Q&A.

---

## 1. ONE-PHASE EXECUTION MODEL — THE 6-HOUR BUILD

There is ONE phase: a **6-hour build** that starts the moment the hackathon goes live (clock = H0:00). Everyone builds in parallel against the **frozen contracts in sections 5, 8 and 10** from minute 0, using mock data (`contracts/sample_events.jsonl`) until the real upstream arrives. The portal's own checkpoints (H4, H16, H28, H36) are all met early. Hours 6–36 are buffer only: soak tests, bug fixes, rehearsals and, if needed, final submission v2.

**What the team is building, in one sentence:** Vaishnavi's simulator pretends to be 10,000–50,000 people watching the cricket final and sends their player heartbeats into Kafka; Surabhi's PySpark jobs turn that stream into live per-city / per-CDN quality numbers in Redis and daily Gold tables in Parquet; Atharv's models predict which viewers are about to quit (and lower their bitrate) and what each viewer should watch next; Rohit's dashboard and viewer app show all of it live over WebSockets; Yuvraj runs the Docker platform, metrics, beacon, chaos tests, GitHub and the final submission.

| Clock | Milestone (portal proof) | Must be TRUE |
|---|---|---|
| T-minus | — | Boilerplate only: repo, branches, compose, Dockerfiles, skeleton folders, images pulled on every laptop, MovieLens downloaded, skill shared |
| 0:00–0:30 | Kick-off | Stack up on every laptop, each member on their `feat/*` branch, mocks running |
| **1:30** | **CP1 + L1 + L2** | 3-broker Kafka healthy, 6 topics created, simulator ≥ 100 events/s, beacon live, `docs/architecture.png` committed |
| 2:00 | Merge window 1 | Everything that runs goes into `dev` |
| **3:30** | **CP2 + L3 + L5** | Spark windows → Redis; NOC tiles live over WebSocket; ALS top-50 in Redis; churn model trained offline |
| 3:30 | Merge window 2 | |
| **4:45** | **CP3 + L4 + L6 + L7** | Full loop live: churn scorer in pipeline, alerts + traffic switch, up-next re-ranking, Gold tables + DQ; 1,000 events/s end to end for 5 min |
| 4:45 | Merge window 3 | |
| **5:30** | **Targets** | 5,000 events/s soak for 10 min; kill-broker drill passed; stretch only if everything is green |
| **6:00** | **Final + code freeze** | README, video, slides, final submission v1, tag `v1.0.0` |

**3-minute stand-up at every merge window** (2:00, 3:30, 4:45, 5:30): done / doing / blocked.

### 1.1 Critical path (who waits for whom)
1. Vaishnavi's topics (0:45) → Surabhi's and Atharv's consumers read real data instead of mocks.
2. Atharv's catalogue + users + viewing history (0:45) → simulator IDs (Vaishnavi), ALS (Atharv), titles in the UI (Rohit).
3. Vaishnavi's HISTORY session logs (2:15) → Atharv's churn training (2:15–3:00).
4. Surabhi's `snap:*` keys + `ch:qoe` (2:30) → Rohit's live NOC.
5. Atharv's `player_actions` (4:15) → Vaishnavi's simulator recovery loop and Rohit's viewer toast.
6. Everything → Yuvraj's soak + chaos drills (4:45–5:30).

### 1.2 Cut list if the clock slips (cut from the top, never from the bottom)
1. Insights page (show the Gold tables in the terminal instead)
2. Trending rail (stretch)
3. Auto-switch toggle (keep the manual "Apply switch" button)
4. Leaflet map (fallback: city table coloured by rebuffer ratio)
5. ALS precision@10 evaluation (keep training)

**NEVER CUT:** simulator → Kafka → Spark → Redis → WebSocket → dashboard, the churn scorer in the pipeline, the alert + switch, the up-next list, the beacon, the kill-broker drill.

---

## 2. PINNED TECH VERSIONS & DOCKER IMAGES (match exactly)

| Component | Version / image | Notes |
|---|---|---|
| Kafka (KRaft, 3 nodes) | `apache/kafka:4.1.2` | NO ZooKeeper, NO `bitnami/kafka`. Each node runs `broker,controller` |
| Kafka UI | `ghcr.io/kafbat/kafka-ui:latest` | Active fork of provectus |
| Spark (stream + batch) | `apache/spark:3.5.7-scala2.12-java17-python3-ubuntu` | Custom `spark/Dockerfile`: `USER root` → `pip install --no-cache-dir redis` → `USER spark` |
| Spark Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7` | Passed with `--packages`; Ivy cache on a volume |
| Spark MLlib (ALS) | bundled with Spark 3.5.7 | |
| Hot store | `redis:8.2-alpine` | `--appendonly yes` |
| Python services | `python:3.11-slim` | simulator, ml-scorer, backend, ops |
| Python libs | confluent-kafka, faker, fastapi, uvicorn[standard], redis, lightgbm, scikit-learn, pandas, pyarrow, numpy, duckdb, httpx, orjson | Pin with `pip freeze > requirements.txt` at T-minus |
| Frontend | Node.js 22 LTS, React + Vite + Tailwind CSS + Recharts + react-leaflet | Build in `node:22-alpine`, serve with `nginx:stable-alpine` |
| Cold lake | Parquet files on a Docker volume `./data/lake` | No MinIO, no HDFS needed |
| IDE / VCS | VS Code + Git Bash (LF) + Docker Desktop (≥ 16 GB RAM laptop for the demo) | |

**Not in v1 (do not add):** ZooKeeper, MinIO, Airflow, PostgreSQL, MongoDB, Flink, Kubernetes, cloud deployment, real video/HLS streaming, LLM chatbots, user login.

---

## 3. TEAM, ROLES, FOLDERS & BRANCHES

Edit files ONLY inside your own folder. Shared files are read-only for everyone except Yuvraj.

| Member | GitHub | Email | Role | Owns folders | Branch | Explains to judges |
|---|---|---|---|---|---|---|
| **Yuvraj Bidarkote** | `Yuvi-007` | yuvrajvbidarkote10@gmail.com | **Team Lead — Platform, Ops & Reliability** (portal: Team Lead + QA & Reliability) | `infra/`, `contracts/`, `ops/`, `scripts/`, `docs/`, root configs | `feat/infra` (manages `main`, `dev`) | Architecture, Docker, metrics panel, beacon, scale & resilience drills |
| **Vaishnavi Gade** | `vaishnavig90` | gadevaishnavigade608@gmail.com | **Kafka & Ingestion Engineer** (portal: Data Engineer – Streaming, ingestion half) | `ingestion/` (`ingestion/kafka/`, `ingestion/simulator/`) | `feat/ingestion` | L1 Simulator, L2 Kafka: KRaft, partitions, keys, RF 3, acks=all, idempotence |
| **Surabhi Pilane** | `surabhi1416` | pilanesurabhi14@gmail.com | **PySpark Engineer** (portal: Data Engineer – Streaming processing + Data Engineer – Batch) | `spark/` (`spark/streaming/`, `spark/batch/`) | `feat/spark` | L3 Stream ETL, L5 hot path, L4 Batch ETL + data quality |
| **Atharv Jadhav** | `Atharvj104` | atharvj261@gmail.com | **ML Engineer** | `ml/` (`ml/reference/`, `ml/train/`, `ml/scorer/`, `ml/rerank.py`) | `feat/ml` | L6 AI: churn model, ALS, re-ranking, reference data |
| **Rohit Salunkhe** | `Rohit3316` | rohitsalunkhe3316@gmail.com | **Full-stack Developer** | `backend/`, `frontend/` | `feat/app` | L7 Frontend, API, WebSockets |

**Locked shared files (Yuvraj owns):** `contracts/topics.json`, `contracts/schemas.md` (sections 5, 8, 10 of this spec), `contracts/cities.json`, `contracts/sample_events.jsonl` (50 sample events for mocks), `infra/docker-compose.yml`, `.env.example`, `scripts/up.sh`, `scripts/reset_demo.sh`, `scripts/chaos_kill_broker.sh`.

---

## 4. DOCKER NETWORK, PORTS, PROFILES & RAM

Network: `streampulse-net` (bridge). Inside containers use service names (`kafka1:9092`, `redis:6379`); from VS Code or the browser use `localhost`.

| Service | Container address | Host | Profile |
|---|---|---|---|
| kafka1 / kafka2 / kafka3 | `kafka1:9092`, `kafka2:9092`, `kafka3:9092` (controller listener 9093) | `localhost:29092 / 29093 / 29094` | core |
| kafka-init (one-shot, runs `ingestion/kafka/create_topics.sh`) | — | — | core |
| kafka-ui | — | `localhost:8080` | core |
| redis | `redis:6379` | `localhost:6379` | core |
| simulator (+ control API) | `simulator:8001` | `localhost:8001` | stream |
| spark-stream (local[4]) | — | Spark UI `localhost:4040` | stream |
| ml-scorer | `ml-scorer:8002` (`/metrics`) | `localhost:8002` | stream |
| ops (metrics + beacon) | `ops:8003` | `localhost:8003` | stream |
| backend (FastAPI) | `backend:8000` | `localhost:8000` (`/docs`) | app |
| frontend | — | `localhost:5173` | app |
| batch (run on demand) | — | Spark UI `localhost:4041` | batch |

- Start everything: `docker compose -f infra/docker-compose.yml --profile core --profile stream --profile app up -d` (wrapped in `scripts/up.sh`).
- Run batch: `docker compose -f infra/docker-compose.yml --profile batch run --rm batch`.
- Kafka heap per node `KAFKA_HEAP_OPTS=-Xmx512m -Xms512m`; Spark stream driver memory 2g; batch 2g. The full stack must stay under ~9 GB (`docker stats`).
- Volumes: `kafka1-data`, `kafka2-data`, `kafka3-data`, `redis-data`, `spark-checkpoints`, `ivy-cache`, bind mount `./data` (lake, reference, models).
- Every service has a `healthcheck`; dependants use `depends_on: condition: service_healthy`.

---

## 5. KAFKA TOPICS & JSON CONTRACTS (frozen)

Broker defaults: `default.replication.factor=3`, `min.insync.replicas=2`, `unclean.leader.election.enable=false`, `auto.create.topics.enable=false` (topics are created by `ingestion/kafka/create_topics.sh`).
Producer settings (every producer): `acks=all`, `enable.idempotence=true`, `linger.ms=20`, `compression.type=lz4`, `batch.size=65536`.
All timestamps are UTC ISO-8601 with milliseconds, e.g. `"2026-12-13T09:15:02.123Z"`. Convert to IST ONLY in React.

| Topic | Key | Partitions | RF | Producer → Consumer |
|---|---|---|---|---|
| `player_heartbeat` | session_id | 6 | 3 | simulator → spark-stream, ml-scorer |
| `engagement_event` | user_id | 3 | 3 | simulator → spark-stream |
| `qoe_alerts` | cdn_node | 3 | 3 | spark-stream → backend |
| `player_actions` | session_id | 3 | 3 | ml-scorer → simulator, backend |
| `cdn_commands` | cdn_node | 1 | 3 | backend → simulator |
| `dead_letter` | none | 1 | 3 | spark-stream |

**player_heartbeat**
```json
{"session_id":"S-000123","user_id":"U-04567","content_id":"MATCH-FINAL-001","cdn_node":"PUN-01","city":"Pune",
 "device":"android","bitrate_kbps":3000,"buffering_ms":0,"dropped_frames":2,"event":"heartbeat",
 "timestamp":"2026-12-13T09:15:02.123Z"}
```
- `event` ∈ `start | heartbeat | buffer_start | buffer_end | bitrate_change | stop`
- `device` ∈ `android | ios | web | smart_tv`
- `bitrate_kbps` ∈ ladder `400 (240p), 800 (360p), 1500 (480p), 3000 (720p), 6000 (1080p)`
- `buffering_ms` ∈ 0–10000 (buffering inside this 10-second heartbeat)
- `cdn_node` ∈ `MUM-01, MUM-02, PUN-01, DEL-01, BLR-01, HYD-01, CHE-01, KOL-01, AHM-01, JAI-01` (city + lat/lon in `contracts/cities.json`)

**engagement_event**
```json
{"user_id":"U-04567","content_id":"T-01234","action":"watchlist","query_text":null,"timestamp":"2026-12-13T09:16:40.010Z"}
```
- `action` ∈ `like | share | watchlist | search | click_recommendation`; `query_text` is filled only when action = `search`.

**qoe_alerts**
```json
{"alert_id":"A-PUN-01-202612130915","scope":"cdn_node","target":"PUN-01","window_start":"2026-12-13T09:15:00.000Z",
 "rebuffer_ratio":0.064,"viewers":4120,"suggested_target":"MUM-02","status":"open","raised_at":"2026-12-13T09:15:06.400Z"}
```
**player_actions**
```json
{"session_id":"S-000123","action":"LOWER_BITRATE","from_kbps":3000,"to_kbps":1500,"churn_score":0.81,
 "model_version":"churn-lgbm-v1","scored_at":"2026-12-13T09:15:07.020Z","event_timestamp":"2026-12-13T09:15:06.900Z"}
```
**cdn_commands**
```json
{"command":"SHIFT_TRAFFIC","from_node":"PUN-01","to_node":"MUM-02","percent":60,"requested_by":"noc","issued_at":"2026-12-13T09:15:20.000Z"}
```
**dead_letter**
```json
{"source_topic":"player_heartbeat","raw_payload":"<original string>","error_reason":"JSON_PARSE_ERROR | MISSING_FIELD | OUT_OF_RANGE","failed_at":"2026-12-13T09:15:05.000Z"}
```

---

## 6. KAFKA & SIMULATOR (ingestion/) — L1, L2 · owner: Vaishnavi

- Python 3.11, `asyncio` + `confluent-kafka` producer, Faker for IDs. One process reaches 5,000 events/s. Env: `SIM_SESSIONS_BASE=10000`, `SIM_MODE=LIVE|HISTORY`.
- **Load math:** 1 heartbeat / 10 s / session. 10,000 sessions ≈ 1,000 heartbeats/s + ~100 engagement/s (normal match). **Surge 5x** → 50,000 sessions ≈ 5,000 heartbeats/s + ~500 engagement/s ≈ **5,500 events/s**. The demo surge IS the 5,000 events/s target.
- **Ground-truth behaviour** (so the churn model is learnable): every session has a hidden patience value; quit probability per heartbeat = `0.002 + 0.6 × rebuffer_ratio_last_60s + 0.1 × (bitrate dropped twice)`. Lowering bitrate cuts that session's buffering by ~70% when its CDN node is degraded.
- **Control API** (FastAPI on 8001): `POST /control/surge {"factor":5}`, `POST /control/cdn-fault {"node":"PUN-01","buffer_rate":0.08}`, `POST /control/match-end`, `POST /control/reset`, `GET /control/state`, `POST /control/inject-bad {"count":5}` (malformed JSON for drill D3).
- **Consumes:** `player_actions` (apply the bitrate step-down to that session) and `cdn_commands` (move `percent` of sessions from `from_node` to `to_node`).
- **HISTORY mode** (`SIM_MODE=HISTORY`, run once, ~5 min): writes `data/history/session_logs/` (per-heartbeat logs with the `quit_within_2min` label, ~2M rows) using the SAME session engine as LIVE, so the churn model learns the real behaviour.
- **Reference data** (Atharv, `ml/reference/build_reference.py`): `data/reference/catalogue.parquet` (5,000 titles: MovieLens movies + Faker language/cast + 1 live match row `MATCH-FINAL-001`), `users.parquet` (50,000 users), `data/history/viewing_history/` (30 days: user_id, content_id, watch_minutes, started_at, city, device — derived from MovieLens ratings). The simulator reads catalogue and users for its IDs.
- **Kafka setup** (Vaishnavi): `ingestion/kafka/kafka.env` (KRaft settings for the 3 nodes, used by compose via `env_file`) and `ingestion/kafka/create_topics.sh` (section 5 table, run by a one-shot `kafka-init` service).
- Counters to Redis every second: `metrics:sim` → `produced_total`, `sim_eps`.

---

## 7. STREAM PROCESSING (spark/streaming/) — L3 · owner: Surabhi

Spark Structured Streaming 3.5.7, `local[4]`, `spark.sql.shuffle.partitions=6`, `maxOffsetsPerTrigger` per query, `startingOffsets=latest` for the demo.

| Query name | Input | Logic | Sink | Trigger |
|---|---|---|---|---|
| `q_bronze_heartbeat` | player_heartbeat | `from_json`; bad rows → `dead_letter` + `bronze/dlq/` | Parquet `bronze/heartbeat/dt=/hour=` | 30 s |
| `q_bronze_engagement` | engagement_event | same | Parquet `bronze/engagement/dt=/hour=` | 30 s |
| `q_qoe_windows` | player_heartbeat | 1-min tumbling window on `timestamp`, watermark 30 s, groupBy cdn_node / city / content_id: `approx_count_distinct(session_id)` viewers, `rebuffer_ratio = sum(buffering_ms) / (count × 10000)`, `avg(bitrate_kbps)` | `foreachBatch` → Redis snapshots + publish `ch:qoe`; alert rule → `qoe_alerts` | 2 s, `outputMode("update")` |
| `q_engagement_recent` | engagement_event | per user last-15-min actions | `foreachBatch` → `recent:{user_id}` sorted sets | 2 s |
| `q_trending` (stretch) | player_heartbeat `event=start` | plays per content, 10-min window sliding 1 min; rank by growth vs previous window | `trending:10m` | 10 s |

- **QoE alert rule:** a cdn_node or city whose current window has `rebuffer_ratio > 0.02` AND ≥ 200 heartbeats, for 2 consecutive updates → one open alert (no duplicates while open). `suggested_target` = healthy node (ratio < 0.01) with the lowest load, preferring the same region (PUN → MUM-01/MUM-02). Alert closes after 2 updates below 0.02.
- **Checkpoints:** every query has its own folder `/data/checkpoints/{query_name}` on the `spark-checkpoints` volume. Never share one.
- **Idempotency:** window results are written with `HSET` / `SET` keyed by `window_start` (overwrite), NEVER `INCR`, so a restart replay cannot double count.
- **Stream metrics:** a `StreamingQueryListener` writes `metrics:stream` (input_rps, processed_rps, batch_duration_ms, end offsets per partition, processed_total, batch_min_event_ts) after every batch.

---

## 8. STORAGE CONTRACTS — L5 (hot) and L4 (cold)

### 8.1 Redis keys (hot store)
| Key | Type | Writer | Content |
|---|---|---|---|
| `snap:qoe:cdn` | string (JSON) | spark | `[{cdn_node, city, viewers, rebuffer_ratio, avg_bitrate_kbps, window_start}]` |
| `snap:qoe:city` | string (JSON) | spark | same, per city with lat/lon |
| `snap:viewers:content` | string (JSON) | spark | top 20 `{content_id, title, viewers}` |
| `alerts:active` | hash node → JSON | spark | open alerts |
| `rec:{user_id}` | string (JSON) | ml (batch ALS) | top 50 `[{content_id, score}]`, re-ranked to 10 at request time |
| `rec:popular:{language}` | string (JSON) | ml | cold-start list |
| `recent:{user_id}` | sorted set, TTL 900 s | spark | member `content_id|action`, score = epoch ms |
| `session:{session_id}` | hash, TTL 120 s | ml-scorer | churn_score, bitrate_kbps, cdn_node, last_action |
| `atrisk:sessions` | sorted set | ml-scorer | session_id → churn_score (≥ 0.6) |
| `recovered:count` | string | ml-scorer | sessions whose score fell below 0.4 after a switch |
| `trending:10m` | sorted set | spark | content_id → growth score |
| `catalog:{content_id}` | hash | ml reference loader | title, genre, language, cast |
| `metrics:sim/stream/ml/app/batch/summary` | hash | each service / ops | see section 12 |
| Pub/sub channels | `ch:qoe`, `ch:alerts`, `ch:atrisk`, `ch:trending`, `ch:metrics`, `ch:actions` | | backend fans these out over WebSockets |

### 8.2 Parquet lake (`./data/lake`, Bronze → Silver → Gold)
- `bronze/heartbeat/dt=YYYY-MM-DD/hour=HH/`, `bronze/engagement/…`, `bronze/dlq/`
- `silver/heartbeat_clean/dt=` — dedup on (session_id, timestamp), valid ranges only
- `gold/watch_time/dt=` — `dt DATE, content_id, title, language, city, watch_minutes DOUBLE, sessions BIGINT, unique_viewers BIGINT`
- `gold/cdn_quality/dt=` — `dt, cdn_node, city, heartbeats BIGINT, rebuffer_ratio DOUBLE, avg_bitrate_kbps DOUBLE, p95_buffering_ms DOUBLE, dropped_frames_per_min DOUBLE, alert_minutes INT`
- `gold/_dq_report/dt=/report.json`

### 8.3 Batch ETL (spark/batch/) — L4 · owner: Surabhi
- One Spark job `python -m spark.batch.run --date YYYY-MM-DD` (default today; `--backfill 30` runs the 30-day history). Each watch heartbeat = 10 s of watch time.
- **Data-quality checks (all must be in the report):** row count > 0; zero nulls in required fields (silver); bitrate in ladder; buffering_ms in 0–10000; duplicates removed (count logged); event timestamps inside `dt`; Gold row counts > 0. Write `metrics:batch` → `gold_rows`, `dq_checks_passed`, `dq_checks_total`.
- Reference loader `python -m ml.reference.load_redis` (Atharv) puts `catalog:*` into Redis.

---

## 9. ML (ml/) — L6 · owner: Atharv

**Real-time churn model**
- Training data: `data/history/session_logs/`; label `quit_within_2min`.
- Features (rolling 60 s per session): `rebuffer_ratio_60s, buffer_events_60s, avg_bitrate_60s, bitrate_drop_pct, dropped_frames_60s, session_age_min, device (categorical), node_rebuffer_ratio` (from `snap:qoe:cdn`). The feature list is frozen in `ml/features.json`.
- Model: LightGBM binary classifier → `data/models/churn-lgbm-v1.txt`. Report AUC, precision and recall at threshold 0.6 in `docs/ml.md`.
- **Serving inside the pipeline:** `ml/scorer` service, consumer group `ml-scorer` on `player_heartbeat`, keeps per-session rolling features in memory, micro-batches up to 500 messages or 100 ms, predicts vectorised. If score ≥ 0.6 and no action in the last 60 s → `LOWER_BITRATE` one ladder step → `player_actions` + `session:*` + `atrisk:sessions`.
- Latency: `ai_p95_ms` = p95 of (action written − message consumed); also log event → score. Target < 500 ms.

**Batch recommendation model**
- Spark MLlib ALS (implicit): `rank=32, regParam=0.1, alpha=10, maxIter=10`; confidence = watch_minutes from 30-day history. Holdout = last 3 days; report precision@10 vs a popularity baseline in `docs/ml.md`.
- Write top 50 per user to `rec:{user_id}` with Redis pipelines; `rec:popular:{language}` for cold start.

**Session-aware re-ranking** (runs in the backend per request, < 50 ms; the logic is owned by the ML Engineer in `ml/rerank.py` and imported by the backend):
`final = norm(als_score) + 0.3 × genre_affinity_15m + 0.2 × language_match_15m + 0.1 × trending_boost − 1.0 × already_watched_today`, where affinity weights are share 3, like 2, watchlist 2, click_recommendation 1, search-genre match 1. Return the top 10, each with a `reason` string (e.g. "Because you liked Thrillers in the last 15 min").

---

## 10. BACKEND API (backend/, FastAPI :8000) — frozen routes · owner: Rohit

CORS allows `http://localhost:5173` and `http://127.0.0.1:5173`. All responses use UTC ISO-8601.

| Route | Returns |
|---|---|
| `GET /api/health` | `{status, redis, kafka}` |
| `GET /api/noc/snapshot` | `{cdn:[…], cities:[…], top_content:[…], alerts:[…], at_risk:{count, recovered, top:[…]}, metrics:{…}}` (first paint only) |
| `GET /api/metrics` | `{events_per_s, consumer_lag, e2e_p95_ms, ai_p95_ms, partitions, ws_clients, produced_total, processed_total}` |
| `GET /api/viewer/session/{session_id}` | `{session_id, bitrate_kbps, quality_label, churn_score, cdn_node, status}` |
| `GET /api/viewer/{user_id}/up-next` | `{user_id, items:[{content_id, title, genre, language, score, reason}]}` (10 items) |
| `GET /api/trending` | top 10 `{content_id, title, growth}` |
| `GET /api/insights/gold?table=watch_time|cdn_quality&dt=` | rows read from Parquet with DuckDB |
| `POST /api/cdn/switch` `{from_node, to_node, percent}` | produces `cdn_commands`, returns the command |
| `POST /api/demo/{surge|cdn-fault|match-end|reset}` | proxies to simulator `:8001/control/*` |
| `WS /ws/noc` | push `{type: "qoe"|"alert"|"atrisk"|"trending"|"metrics", data, server_ts}` |
| `WS /ws/viewer/{session_id}` | push `{type: "quality"|"action"|"up_next", data, server_ts}` |

- Live tiles are PUSHED from Redis pub/sub → WebSocket. No polling for live data (rule: "push, not refresh").
- `e2e_p95_ms`: on each `ch:qoe` push the backend records `push_time − batch_min_event_ts` (conservative) into a rolling 2-minute histogram → `metrics:app`.

---

## 11. FRONTEND (frontend/) — L7 · owner: Rohit

- React + Vite + Tailwind + Recharts + react-leaflet (OpenStreetMap tiles; offline fallback = static India SVG with city dots). Convert UTC → IST (`Asia/Kolkata`) ONLY here.
- **`/viewer`**: player area (looping clip labelled "simulated stream" or animated placeholder); **quality badge** (240p–1080p from bitrate, coloured, animates on change, toast "Auto-switched to keep you watching" when a `LOWER_BITRATE` action arrives); **Up next** rail (10 re-ranked cards with reason); **Trending now** rail (stretch).
- **`/noc`**: KPI row (live viewers, events/s, consumer lag, e2e p95, AI p95 — the metrics panel); India map with city bubbles sized by viewers and coloured by rebuffer ratio; CDN health table; QoE alert feed with **Apply switch** button + Auto-switch toggle; at-risk vs recovered counters; top content; demo control panel (Surge 5x, Pune fault, Match end, Reset). A "LIVE · updated Xs ago" pill on every tile.
- **`/insights`**: Gold tables (watch time by title/language/city; CDN quality).

---

## 12. OPS, METRICS PANEL & SAARTHI BEACON (ops/) · owner: Yuvraj

- Every 10 s `ops` computes: `sim_eps`, `kafka_eps` (delta of end offsets ÷ 10 s), `stream_eps`, `partitions` (6), `lag` = Kafka end offsets − Spark processed offsets (from `metrics:stream`), `hot_writes_ps`, `ai_scored_ps`, `ai_p95_ms`, `e2e_p95_ms`, `ws_clients`, `gold_rows`, `dq_checks`, `produced_total`, `processed_total` → `metrics:summary` + publish `ch:metrics`.
- Beacon: copy the exact Python snippet from the Saarthi **Live telemetry** tab; read `SAARTHI_URL`, `SAARTHI_APIKEY`, `HACK_ID`, `TEAM_ID`, `BEACON_KEY` from `.env`. NEVER commit the beacon key; it is shown only once.
- Honest numbers only: mentors spot-check them against Kafka UI and Spark UI in the demo.

---

## 13. RELIABILITY & CHAOS DRILLS (all must pass before 5:30) · owner: Yuvraj (each owner fixes their layer)

| Drill | How | Pass condition |
|---|---|---|
| D1 Kill a broker | `scripts/chaos_kill_broker.sh kafka2` during the 5,000 eps soak, restart after 60 s | Producers and Spark keep running; dashboard has no gap; `produced_total` = `processed_total` after drain |
| D2 Kill the stream job | `docker restart spark-stream` | Resumes from checkpoint; no double counts in Redis snapshots |
| D3 Malformed JSON | `POST /control/inject-bad {"count":5}` | Stream survives; 5 rows in `dead_letter` + `bronze/dlq/` |
| D4 Soak | Surge 5x for 10 min | lag < 10,000; e2e p95 < 3 s; AI p95 < 500 ms; screenshots in `docs/proofs/` |
| D5 RAM | `docker stats` during D4 | Laptop stays responsive; total < 75% RAM |

`scripts/reset_demo.sh` returns everything to a clean 10k-session baseline in under 30 s (resets simulator state, deletes `snap:*`, `alerts:*`, `atrisk:*`; keeps `rec:*`, `catalog:*`, the lake and checkpoints).

---

## 14. DEMO SCRIPT (10 min) & FINAL SUBMISSION

| Time | Show | Rubric hit |
|---|---|---|
| 0:00–1:00 | Architecture diagram: 7 layers, why Kafka RF3, why Redis + Parquet | Architecture |
| 1:00–2:30 | Stack already up; Kafka UI (3 brokers); NOC at normal match ~1,100 events/s | Pipeline |
| 2:30–4:00 | **Surge 5x** → ~5,500 events/s, map grows, lag stays low | Scale |
| 4:00–6:00 | **Pune fault** → alert raised → Apply switch → PUN-01 ratio drops; at-risk sessions get bitrate switch → recovered counter rises | AI + Pipeline + UX |
| 6:00–7:00 | **Kill kafka2 live** → counters still match | Resilience |
| 7:00–8:30 | **Match end** → viewer app Up next re-ranked with reasons; trending rail | AI + UX + Stretch |
| 8:30–9:30 | Insights: Gold tables + DQ report | Batch |
| 9:30–10:00 | Targets table with live numbers; who owned what | Teamwork |

**Final submission checklist:** repo link · README (run with `scripts/up.sh`, ports, owners, architecture) · 2–3 min video · 5-slide pitch · `docs/architecture.png` · notes for judges · stretch box ticked only if it works live. Yuvraj submits v1 at 5:45; v2 only after rehearsal fixes later in the 36-hour window; keep v3 as an emergency spare. Only Yuvraj presses Submit.

---

## 15. TEAM OPERATING WORKFLOW (6-hour edition)

- **Branches:** `main` (protected, demo-ready) ← `dev` (integration) ← `feat/infra`, `feat/ingestion`, `feat/spark`, `feat/ml`, `feat/app`. Never push directly to `main` or `dev`. Never `git push --force` or `git reset --hard` on shared branches.
- **PRs:** small, into `dev`, linked `Closes #<id>` (task IDs from section 16), approved by Yuvraj, merged at the merge windows **2:00, 3:30, 4:45, 5:30**. Pull `dev` into your branch right after every merge window. `dev` → `main` at 5:30 and at freeze.
- **Commits:** Conventional Commits with your folder as scope: `feat(ingestion): …`, `feat(spark): …`, `fix(ml): …`, `feat(app): …`, `chore(infra): …`. Commit at least every 30 minutes from YOUR OWN GitHub account: the Saarthi team space counts commits per member.
- **Proofs for the portal AI:** each step gets `docs/proofs/<step>.md` (what works, numbers, screenshot, commit link) before pressing "Ask AI to check". 5 AI checks per step, 3 minutes apart, so don't waste them.
- **Labels:** `L1…L7`, `cp1 cp2 cp3 final`, `infra ingestion spark ml app`, `blocker` (red). Board: Backlog → Ready → In Progress → In Review → Done.
- **10-minute blocker rule (6-hour build):** stuck > 10 min on the same error → `blocker` label + message in team chat + VS Code Live Share with Yuvraj. Never sit on a blocker.
- **Mock first:** if your upstream isn't ready, read `contracts/sample_events.jsonl` or the mock values in section 8 and keep building. Switch to real data at the next merge window.
- **DO:** UTC everywhere except React; secrets, ports and modes from `.env`; service names inside Docker; LF line endings; run the verification command before committing.
- **DON'T:** commit `.env`, the beacon key, `node_modules/`, `.venv/`, `__pycache__/`, `data/`, `*.parquet`, model binaries; edit another folder or shared files without an approved Issue; hardcode `localhost` in Dockerized code; add out-of-scope features.
- **Post-hackathon v2 backlog (log, don't build):** login/auth, real HLS video, Kubernetes, cloud deploy, Airflow scheduling, LLM features, mobile app.

---

## 16. TASK BOARD — EVERY MEMBER'S TASKS (create one GitHub Issue per row)

Times are build-clock times (0:00 = hackathon goes live). "DoD" = definition of done: the task is finished only when its check passes.

### 16.1 Yuvraj Bidarkote (`Yuvi-007`) — Team Lead: Platform, Ops & Reliability
| ID | When | Task | DoD |
|---|---|---|---|
| Y-0 | T-minus | Repo `streampulse`, branches, protection on `main`/`dev`, labels, Projects board, Issues for every row of section 16, `PROJECT_RULES.md`, `.gitignore`, `.gitattributes`, `.env.example`, `contracts/*` | All 5 members cloned; board shows every task |
| Y-1 | T-minus | `infra/docker-compose.yml` with every service of section 4 (pinned images, healthchecks, profiles, volumes), `scripts/up.sh`; Dockerfile + `requirements.txt` + empty `main.py` per service | `docker compose --profile core up -d` healthy on all 5 laptops; all images pulled |
| Y-2 | T-minus | Upload the `streampulse-team-mentor` skill to Gemini and share it with the 4 teammates | Each teammate can type `/streampulse-team-mentor` |
| Y-3 | 0:00–0:30 | Stack up on the demo laptop; create the Saarthi beacon key; put it in `.env` | Beacon test call returns OK |
| Y-4 | 0:30–1:30 | `ops/` service: reads `metrics:*` + Kafka end offsets, computes all fields of section 12, writes `metrics:summary`, publishes `ch:metrics`, beacons every 10 s | Saarthi telemetry tab shows live `sim_eps` and `partitions` → **CP1** |
| Y-5 | 0:30–1:30 | `docs/architecture.png` (7 layers, topics, Redis, lake) + README skeleton | Committed; submit L1/L2/CP1 proofs with Vaishnavi |
| Y-6 | 2:00, 3:30 | Merge windows 1 and 2: review PRs, merge into `dev`, run whole stack from `dev` | Stack healthy from `dev` |
| Y-7 | 2:00–3:30 | `scripts/reset_demo.sh`, `scripts/chaos_kill_broker.sh`; run drills D2, D3 with Surabhi/Vaishnavi | Both drills pass; proof in `docs/proofs/` |
| Y-8 | 3:30–4:45 | Aggregate `e2e_p95_ms` (from Rohit) + `ai_p95_ms` (from Atharv) into the beacon; run 1,000 eps for 5 min | Portal auto-ticks **CP3** |
| Y-9 | 4:45–5:30 | Surge 5x soak 10 min (D4), kill-broker drill D1, RAM check D5 | All targets green with screenshots |
| Y-10 | 5:30–6:00 | Merge `dev` → `main`, tag `v1.0.0`, README final, 5-slide pitch, final submission v1 (only Yuvraj submits) | Portal shows "Version 1 is in" |

### 16.2 Vaishnavi Gade (`vaishnavig90`) — Kafka & Ingestion (L1, L2)
| ID | When | Task | DoD |
|---|---|---|---|
| V-0 | T-minus | Boilerplate: `ingestion/kafka/kafka.env` (3 KRaft nodes, section 5 broker defaults), `create_topics.sh` skeleton, simulator folder skeleton | Reviewed by Yuvraj |
| V-1 | 0:00–0:45 | Bring up 3 brokers; `create_topics.sh` creates the 6 topics of section 5 (partitions, RF 3, `min.insync.replicas=2`) via the `kafka-init` service | `kafka-topics.sh --describe` shows RF 3 + ISR 3 for all; visible in Kafka UI |
| V-2 | 0:45–1:30 | Simulator LIVE: 10,000 sessions, `player_heartbeat` every 10 s + `engagement_event`, idempotent producer (`acks=all`), IDs from Atharv's catalogue/users (mock IDs until 0:45), `metrics:sim` | ≥ 1,000 events/s in Kafka UI; ≥ 100 eps for 1 min auto-ticks **L1** |
| V-3 | 1:30–2:15 | `SIM_MODE=HISTORY`: same session engine writes `data/history/session_logs/` with `quit_within_2min` label | ~2M rows handed to Atharv by 2:15 |
| V-4 | 2:15–3:30 | Control API on :8001: surge, cdn-fault, match-end, reset, inject-bad, state | Each endpoint changes the stream visibly in Kafka UI / metrics |
| V-5 | 3:30–4:30 | Consume `player_actions` (step bitrate down, cut buffering) and `cdn_commands` (move sessions between nodes) | After a switch, PUN-01 viewers drop and MUM-02 viewers rise |
| V-6 | 4:30–4:45 | Surge to 50,000 sessions | Producer side ≥ 5,000 events/s sustained |
| V-7 | 4:45–5:30 | Support soak + kill-broker drill: producers keep running while `kafka2` is down | No producer errors lost; `produced_total` = `processed_total` after drain |
| V-8 | 5:30–6:00 | Write judge answers for L1/L2 in `docs/qa/ingestion.md` | Can explain partitions, keys, RF 3, ISR 2, acks=all, idempotence, KRaft |

### 16.3 Surabhi Pilane (`surabhi1416`) — PySpark (L3, L5 hot path, L4)
| ID | When | Task | DoD |
|---|---|---|---|
| S-0 | T-minus | Boilerplate: `spark/Dockerfile` (adds `redis`), spark-submit commands with `--packages`, empty query modules | Container starts, Spark UI on :4040 |
| S-1 | 0:00–1:00 | Read both topics (mock until 0:45), `from_json` with schemas, bad rows → `dead_letter` + `bronze/dlq/`; `q_bronze_heartbeat`, `q_bronze_engagement` | Parquet files appear in `data/lake/bronze/…` |
| S-2 | 1:00–2:30 | `q_qoe_windows`: 1-min windows per cdn_node / city / content_id (viewers, rebuffer_ratio, avg bitrate) → `snap:qoe:*`, `snap:viewers:content`, publish `ch:qoe`; `StreamingQueryListener` → `metrics:stream` | `redis-cli GET snap:qoe:cdn` updates every 2 s → **L3 + L5** |
| S-3 | 2:30–3:30 | QoE alert rule + `suggested_target` → `qoe_alerts` + `alerts:active`; `q_engagement_recent` → `recent:{user_id}` (TTL 900 s) | `POST /control/cdn-fault` on PUN-01 raises exactly one alert |
| S-4 | 3:30–4:30 | Batch ETL `spark.batch.run`: Bronze → Silver (dedup, ranges) → Gold `watch_time`, `cdn_quality` + DQ report + `metrics:batch` | Gold rows > 0, all DQ checks in report → **L4** |
| S-5 | 4:30–5:30 | Latency tuning for the soak (trigger, `maxOffsetsPerTrigger`); restart drill D2 (no double counts); stretch `q_trending` only if green | Lag < 10,000 during soak; e2e p95 < 3 s |
| S-6 | 5:30–6:00 | Judge answers in `docs/qa/spark.md` | Can explain windows, watermarks, update mode, checkpoints, foreachBatch idempotency, Bronze/Silver/Gold |

### 16.4 Atharv Jadhav (`Atharvj104`) — ML Engineer (L6)
| ID | When | Task | DoD |
|---|---|---|---|
| A-0 | T-minus | Download MovieLens to `data/raw/`; `ml/` skeleton; draft `ml/features.json` | Files present (data is not code) |
| A-1 | 0:00–0:45 | `ml/reference/build_reference.py`: catalogue (5,000 titles + `MATCH-FINAL-001`), 50,000 users, 30-day viewing history from MovieLens; `load_redis.py` → `catalog:*` | Parquet files in `data/reference/` + `data/history/viewing_history/`; shared with team at 0:45 |
| A-2 | 0:45–1:45 | ALS (Spark MLlib, implicit) → top 50 to `rec:{user_id}`, `rec:popular:{language}`; precision@10 vs popularity in `docs/ml.md` | `redis-cli GET rec:U-00001` returns 50 items |
| A-3 | 1:45–2:15 | `ml/rerank.py` (pure function, section 9 formula, returns 10 items with `reason`) + unit test | Test passes in < 50 ms per call |
| A-4 | 2:15–3:00 | Churn LightGBM on Vaishnavi's session logs → `data/models/churn-lgbm-v1.txt`; AUC, precision, recall @ 0.6 in `docs/ml.md` | AUC reported; model loads |
| A-5 | 3:00–4:15 | `ml/scorer` service in pipeline: consume `player_heartbeat`, rolling 60 s features, micro-batch predict, `LOWER_BITRATE` → `player_actions`, `session:*`, `atrisk:sessions`, `recovered:count`, `metrics:ml` (`ai_p95_ms`, `ai_scored_ps`) | During a Pune fault at-risk count rises, then recovered rises → **L6** |
| A-6 | 4:15–4:45 | Pair with Rohit: plug `rerank.py` into `/api/viewer/{user_id}/up-next` | Up next changes after a few `like` events |
| A-7 | 4:45–5:30 | Verify AI p95 < 500 ms during soak; trending scoring helper for stretch if green | Number in `docs/proofs/` |
| A-8 | 5:30–6:00 | Judge answers in `docs/qa/ml.md` | Can explain features, labels, threshold, ALS implicit feedback, re-ranking, how the model is served in the pipeline |

### 16.5 Rohit Salunkhe (`Rohit3316`) — Full-stack (L7)
| ID | When | Task | DoD |
|---|---|---|---|
| R-0 | T-minus | Boilerplate: FastAPI app skeleton, React + Vite + Tailwind scaffold, nginx config, Dockerfiles | `localhost:8000/docs` and `localhost:5173` load |
| R-1 | 0:00–1:00 | All section 10 routes returning mock data; `WS /ws/noc` pushing mock updates; Redis pub/sub fan-out skeleton | Swagger shows every route; WS test client receives messages |
| R-2 | 1:00–2:30 | `/noc`: KPI row (metrics panel), CDN health table, alert feed, map (Leaflet or fallback table) — all fed by the WebSocket | Tiles move with mock pushes |
| R-3 | 2:30–3:30 | Switch to real Redis channels; "Apply switch" → `POST /api/cdn/switch` → `cdn_commands`; demo control panel via `/api/demo/*` | Pune alert → button → PUN-01 ratio drops on screen |
| R-4 | 3:30–4:45 | `/viewer`: quality badge from `/ws/viewer/{session_id}`, "Auto-switched" toast, Up next (with Atharv), at-risk vs recovered counters on NOC; `e2e_p95_ms` + `ws_clients` → `metrics:app` | **L7** proof; e2e p95 visible in the KPI row |
| R-5 | 4:45–5:30 | Polish, IST times, "LIVE · updated Xs ago" pills; stretch: trending rail + insights table if green | No hard-coded numbers anywhere |
| R-6 | 5:30–6:00 | Record the 2–3 min demo video with Yuvraj; judge answers in `docs/qa/app.md` | Video link ready for the submission |


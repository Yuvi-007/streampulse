# StreamPulse Frozen Contracts (v1.1 - Single Source of Truth)

> **LOCKED FILE:** Owned exclusively by `@Yuvi-007`. Open a GitHub Issue before requesting any change.
> **Timestamps:** UTC ISO-8601 with milliseconds (`2026-12-13T09:15:02.123Z`) everywhere except React (convert to IST `Asia/Kolkata` ONLY in React).
> **Pinned Demo Viewer:** `S-DEMO-001` / `U-00001` pinned permanently to `PUN-01` (`Pune`) and guaranteed in Redis ALS `rec:U-00001`.

---

## 1. Kafka Event Schemas

### `player_heartbeat` (6 partitions, RF=3, min.isr=2, key=`session_id`)
```json
{
  "session_id": "S-000123",
  "user_id": "U-04567",
  "content_id": "MATCH-FINAL-001",
  "cdn_node": "PUN-01",
  "city": "Pune",
  "device": "android",
  "bitrate_kbps": 3000,
  "buffering_ms": 0,
  "dropped_frames": 2,
  "event": "heartbeat",
  "timestamp": "2026-12-13T09:15:02.123Z"
}
```
* `event`: `start` | `heartbeat` | `buffer_start` | `buffer_end` | `bitrate_change` | `stop`
* `device`: `android` | `ios` | `web` | `smart_tv`
* `bitrate_kbps` ladder: `400` (240p), `800` (360p), `1500` (480p), `3000` (720p), `6000` (1080p)
* `buffering_ms`: `0`-`10000`

### `engagement_event` (3 partitions, RF=3, min.isr=2, key=`user_id`)
```json
{
  "user_id": "U-04567",
  "content_id": "T-01234",
  "action": "watchlist",
  "query_text": null,
  "timestamp": "2026-12-13T09:16:40.010Z"
}
```
* `action`: `like` | `share` | `watchlist` | `search` | `click_recommendation` (`query_text` non-null only for `search`)

### `qoe_alerts` (3 partitions, RF=3, min.isr=2, key=`cdn_node`)
```json
{
  "alert_id": "A-PUN-01-202612130915",
  "scope": "cdn_node",
  "target": "PUN-01",
  "window_start": "2026-12-13T09:15:00.000Z",
  "rebuffer_ratio": 0.064,
  "viewers": 4120,
  "suggested_target": "MUM-02",
  "status": "open",
  "raised_at": "2026-12-13T09:15:06.400Z"
}
```

### `player_actions` (3 partitions, RF=3, min.isr=2, key=`session_id`)
```json
{
  "session_id": "S-000123",
  "action": "LOWER_BITRATE",
  "from_kbps": 3000,
  "to_kbps": 1500,
  "churn_score": 0.81,
  "model_version": "churn-lgbm-v1",
  "scored_at": "2026-12-13T09:15:07.020Z",
  "event_timestamp": "2026-12-13T09:15:06.900Z"
}
```

### `cdn_commands` (1 partition, RF=3, min.isr=2, key=`cdn_node`)
```json
{
  "command": "SHIFT_TRAFFIC",
  "from_node": "PUN-01",
  "to_node": "MUM-02",
  "percent": 60,
  "requested_by": "noc",
  "issued_at": "2026-12-13T09:15:20.000Z"
}
```

### `dead_letter` (1 partition, RF=3, min.isr=2, key=`null`)
```json
{
  "source_topic": "player_heartbeat",
  "raw_payload": "<original string>",
  "error_reason": "JSON_PARSE_ERROR",
  "failed_at": "2026-12-13T09:15:05.000Z"
}
```

---

## 2. Redis Keys & Pub/Sub Channels (v1.1)

| Key / Channel | Type | Writer | Notes |
| :--- | :--- | :--- | :--- |
| `snap:qoe:cdn` | string (JSON) | spark | `[{cdn_node, city, viewers, rebuffer_ratio, avg_bitrate_kbps, window_start}]` |
| `snap:qoe:city` | string (JSON) | spark | Same per city with `lat`/`lon` |
| `snap:viewers:content` | string (JSON) | spark | Top 20 `[{content_id, title, viewers}]` |
| `alerts:active` | hash | spark | Field = `{scope}:{target}` (e.g., `cdn_node:PUN-01`, `city:Pune`) -> JSON |
| `rec:{user_id}` | string (JSON) | ml | Top 50 `[{content_id, score}]` from ALS |
| `rec:popular:{language}` | string (JSON) | ml | Cold-start fallback list |
| `recent:{user_id}` | zset (TTL 900s) | spark | Member `content_id:action`, score = epoch ms |
| `session:{session_id}` | hash (TTL 120s) | ml-scorer | `churn_score`, `bitrate_kbps`, `cdn_node`, `last_action` |
| `atrisk:sessions` | zset | ml-scorer | `session_id` -> `churn_score` (>= 0.6) |
| `recovered:count` | string | ml-scorer | Sessions whose score fell < 0.4 after switch |
| `trending:10m` | zset | spark | `content_id` -> growth score (stretch +5) |
| `catalog:{content_id}` | hash | ml | `title`, `genre`, `language`, `cast` |
| `metrics:{sim|stream|ml|app|batch|summary}` | hash | respective service / ops | `metrics:stream` includes `batch_max_event_ts` |
| `ch:qoe`, `ch:alerts`, `ch:trending` | Pub/Sub | spark | Backend subscribes & pushes over WebSockets |
| `ch:actions`, `ch:atrisk` | Pub/Sub | ml-scorer | Backend subscribes & pushes over WebSockets |
| `ch:metrics` | Pub/Sub | ops | Backend subscribes & pushes over WebSockets |

---

## 3. Service HTTP & WebSocket Routes (v1.1)

### Backend (`backend:8000` / `localhost:8000`)
* `GET /api/health`
* `GET /api/noc/snapshot` (first paint only)
* `GET /api/metrics`
* `GET /api/viewer/session/{session_id}`
* `GET /api/viewer/{user_id}/up-next` (calls `GET http://ml-scorer:8002/rerank/{user_id}`)
* `POST /api/viewer/engage` (produces `{user_id, content_id, action, query_text}` to Kafka `engagement_event`)
* `GET /api/trending`
* `GET /api/insights/gold?table=watch_time|cdn_quality&dt=latest` (`dt` optional, defaults to newest partition)
* `POST /api/cdn/switch` (produces `cdn_commands`)
* `POST /api/demo/{surge|cdn-fault|match-end|reset|inject-bad}` (proxies to `simulator:8001/control/*`)
* `WS /ws/noc`
* `WS /ws/viewer/{session_id}`

### Simulator Control API (`simulator:8001` / `localhost:8001`)
* `POST /control/surge`, `POST /control/cdn-fault`, `POST /control/match-end`, `POST /control/reset`, `POST /control/inject-bad`, `GET /control/state`

### ML Scorer & Re-Ranker (`ml-scorer:8002` / `localhost:8002`)
* `GET /health`, `GET /metrics`, `GET /rerank/{user_id}`

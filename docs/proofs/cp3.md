# Checkpoint 3 — Full Loop Live (L4 + L6 + L7)

**Target clock:** H4:45 · **Owners:** all five
**Commit:** `<sha>` · **Captured at (UTC):** `YYYY-MM-DDTHH:MM:SS.mmmZ`

## Must be true
- [ ] Churn scorer in the pipeline: `LOWER_BITRATE` → `player_actions`, `atrisk:sessions`, `recovered:count`
- [ ] Pune fault raises exactly one alert in `alerts:active` (field `cdn_node:PUN-01`) → Apply switch → PUN-01 ratio drops
- [ ] Up next for `U-00001` re-ranked via `GET http://ml-scorer:8002/rerank/{user_id}`, 10 items with `reason`
- [ ] Gold `watch_time` + `cdn_quality` written, DQ report all checks passed
- [ ] 1,000 events/s end to end for 5 minutes (portal auto-tick)

## Evidence

### Sustained load (5 min)
| Metric (`localhost:8003/metrics`) | Start | +5 min |
|---|---|---|
| `kafka_eps` | | |
| `stream_eps` | | |
| `lag` | | |
| `e2e_p95_ms` | | |
| `ai_p95_ms` | | |
| `produced_total` | | |
| `processed_total` | | |

### Alert → switch → recovery
```bash
curl -s -X POST localhost:8001/control/cdn-fault -H 'content-type: application/json' -d '{"node":"PUN-01","buffer_rate":0.08}'
docker exec sp-redis redis-cli HGETALL alerts:active
docker exec sp-redis redis-cli ZCARD atrisk:sessions
docker exec sp-redis redis-cli GET recovered:count
```
| Step | Time (UTC) | PUN-01 rebuffer_ratio | At-risk | Recovered |
|---|---|---|---|---|
| Fault injected | | | | |
| Alert raised | | | | |
| Switch applied | | | | |
| Recovered | | | | |

### Batch + DQ
```bash
docker compose -f infra/docker-compose.yml --profile batch run --rm batch
docker exec sp-redis redis-cli HGETALL metrics:batch
```
| `gold_rows` | `dq_checks` |
|---|---|
| | `passed/total` |

### Screenshots
- NOC alert + switch: `![alert](img/cp3-alert.png)`
- Viewer quality badge + toast + Up next: `![viewer](img/cp3-viewer.png)`
- Saarthi CP3 tick: `![portal](img/cp3-portal.png)`

## Notes for the reviewer
<!-- Anything partial, known gaps, or deviations with their approved Issue number. -->

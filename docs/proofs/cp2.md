# Checkpoint 2 — Stream ETL + Hot Store (L3 + L5)

**Target clock:** H3:30 · **Owners:** Surabhi (L3/L5), Atharv (ALS), Rohit (NOC tiles)
**Commit:** `<sha>` · **Captured at (UTC):** `YYYY-MM-DDTHH:MM:SS.mmmZ`

## Must be true
- [ ] `q_qoe_cdn_city` and `q_viewers_content` running with separate checkpoints
- [ ] `snap:qoe:cdn`, `snap:qoe:city`, `snap:viewers:content` refresh every ~2 s
- [ ] `ch:qoe` pushes reach the NOC over `WS /ws/noc` (no polling)
- [ ] ALS top-50 in Redis for active users, including `rec:U-00001`
- [ ] Churn model trained offline (`data/models/churn-lgbm-v1.txt`)

## Evidence

### Spark queries
- Spark UI (`localhost:4040`) → Structured Streaming tab: `![spark](img/cp2-spark-ui.png)`

| Query | Trigger | Input rows/s | Processed rows/s | Checkpoint dir |
|---|---|---|---|---|
| `q_qoe_cdn_city` | 2 s | | | `/data/checkpoints/q_qoe_cdn_city` |
| `q_viewers_content` | 2 s | | | `/data/checkpoints/q_viewers_content` |

### Hot store
```bash
docker exec sp-redis redis-cli GET snap:qoe:cdn
docker exec sp-redis redis-cli HGETALL metrics:stream
docker exec sp-redis redis-cli GET rec:U-00001
```
```
<paste output: window_start advances between two reads ~2 s apart>
```

| Metric (`localhost:8003/metrics`) | Value |
|---|---|
| `stream_eps` | |
| `lag` | |
| `hot_writes_ps` | |
| `processed_total` | |

### NOC
- Live tiles moving: `![noc](img/cp2-noc.png)`

## Notes for the reviewer
<!-- Anything partial, known gaps, or deviations with their approved Issue number. -->

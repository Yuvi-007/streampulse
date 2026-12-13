# Checkpoint 1 — Ingestion Live (L1 + L2)

**Target clock:** H1:30 · **Owners:** Vaishnavi (L1/L2), Yuvraj (ops, beacon, architecture)
**Commit:** `<sha>` · **Captured at (UTC):** `YYYY-MM-DDTHH:MM:SS.mmmZ`

## Must be true
- [ ] 3 KRaft brokers healthy (`kafka1`, `kafka2`, `kafka3`), no ZooKeeper
- [ ] 6 topics created with the partitions from `contracts/topics.json`, RF 3, `min.insync.replicas=2`
- [ ] Simulator ≥ 100 events/s for 1 minute (portal auto-tick for L1)
- [ ] `ops` publishing `metrics:summary` / `ch:metrics`; beacon live in the Saarthi telemetry tab
- [ ] `docs/architecture.png` committed

## Evidence

### Brokers and topics
```bash
docker compose -f infra/docker-compose.yml ps
docker exec sp-kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --describe
```
```
<paste output: every partition shows Replicas: 3 brokers, Isr: 3 brokers>
```

| Topic | Partitions | RF | min.isr | ISR OK |
|---|---|---|---|---|
| `player_heartbeat` | 6 | 3 | 2 | ☐ |
| `engagement_event` | 3 | 3 | 2 | ☐ |
| `qoe_alerts` | 3 | 3 | 2 | ☐ |
| `player_actions` | 3 | 3 | 2 | ☐ |
| `cdn_commands` | 1 | 3 | 2 | ☐ |
| `dead_letter` | 1 | 3 | 2 | ☐ |

### Throughput
```bash
curl -s localhost:8003/metrics
docker exec sp-redis redis-cli HGETALL metrics:sim
```
| Metric | Value |
|---|---|
| `sim_eps` | |
| `kafka_eps` | |
| `produced_total` | |
| `partitions` | |

### Screenshots
- Kafka UI brokers + topics: `![kafka-ui](img/cp1-kafka-ui.png)`
- Saarthi telemetry tab: `![beacon](img/cp1-beacon.png)`

## Notes for the reviewer
<!-- Anything partial, known gaps, or deviations with their approved Issue number. -->

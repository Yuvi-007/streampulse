# Final — Scale & Resilience (Chaos / Failover)

**Target clock:** H5:30 · **Owner:** Yuvraj (each layer owner fixes their layer)
**Commit:** `<sha>` · **Captured at (UTC):** `YYYY-MM-DDTHH:MM:SS.mmmZ`

## Targets
| Target | Required | Measured | Pass |
|---|---|---|---|
| Combined throughput, 10 min | ≥ 5,000 events/s | | ☐ |
| End-to-end p95 (event → screen) | < 3,000 ms | | ☐ |
| AI scoring p95 | < 500 ms | | ☐ |
| Consumer lag during soak | < 10,000 | | ☐ |
| Broker kill, no data lost | `delta_processed ≥ delta_produced` | | ☐ |
| Docker RAM during soak | < 75% of host RAM | | ☐ |

## D1 — Kill a broker
```bash
scripts/chaos_kill_broker.sh kafka3
```
```
<paste full script output, including the "Broker down" partition table and PASS/FAIL line>
```
| Field | Value |
|---|---|
| Broker stopped | `kafka3` |
| Down window (s) | |
| Unavailable partitions while down | 0 |
| Under-min-ISR partitions while down | 0 |
| ISR restored after restart (s) | |
| `delta_produced` | |
| `delta_processed` | |
| Dashboard gap observed | none / `<seconds>` |

## D2 — Kill the stream job
```bash
docker restart sp-spark-stream
```
- [ ] Resumed from checkpoint (Spark UI shows the same query IDs)
- [ ] `snap:*` values did not double after restart

## D3 — Malformed JSON
```bash
curl -s -X POST localhost:8001/control/inject-bad -H 'content-type: application/json' -d '{"count":5}'
```
- [ ] Stream survived · `dead_letter` +5 · `bronze/dlq/` +5 rows

## D4 — Soak (Surge 5x, 10 min)
```bash
curl -s -X POST localhost:8001/control/surge -H 'content-type: application/json' -d '{"factor":5}'
```
| Minute | `kafka_eps` | `stream_eps` | `lag` | `e2e_p95_ms` | `ai_p95_ms` |
|---|---|---|---|---|---|
| 0 | | | | | |
| 5 | | | | | |
| 10 | | | | | |

## D5 — RAM
```bash
docker stats --no-stream
```
```
<paste output>
```

## Reset after drills
```bash
scripts/reset_demo.sh
```

## Screenshots
- Kafka UI with one broker offline: `![broker-down](img/final-broker-down.png)`
- NOC KPI row during soak: `![soak](img/final-soak.png)`
- `docker stats`: `![ram](img/final-ram.png)`

## Notes for the reviewer
<!-- Anything partial, known gaps, or deviations with their approved Issue number. -->

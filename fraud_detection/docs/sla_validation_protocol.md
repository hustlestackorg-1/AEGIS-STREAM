# AEGIS SLA Validation Protocol

**Version**: 2.0  
**Owner**: Platform Engineering / SRE  
**Purpose**: Formal verification that AEGIS survives real failure modes without violating production SLAs or corrupting decisions.

---

## Definitions

### Recovery (Formal Definition)

**Recovery** is achieved at time _T_ if and only if **all four** of the following predicates hold simultaneously:

```
Recovery(T) ≡
  p99_latency(T, T+30s)           < SLA_P99_MS           (150ms)
  ∧ kafka_consumer_lag(T)         < lag_baseline + 2000  (messages)
  ∧ scoring_rate(T, T+10s)        ≥ 0.80 × peak_tps × 10
  ∧ circuit_breaker_state(T)      = CLOSED               (if applicable)
```

**Recovery time** = `T − t_restore`, where `t_restore` is the moment the failure is removed (e.g., Redis restored, Kafka unpaused).

> **Why all four?** Latency alone is insufficient — a system with p99 = 140ms but a Kafka lag of 200,000 is not recovered. Scoring rate alone is insufficient — a system processing old queued messages but rejecting new ones is not recovered.

---

### Duplicate Invariant

AEGIS uses **at-least-once** Kafka semantics. This is a **deliberate transport-layer choice** — it guarantees no loss at the cost of possible re-delivery.

**Therefore the invariant is NOT:**
> ~~"Zero transit-layer duplicates"~~  
> *(Impossible under at-least-once delivery. Claiming this would mean exactly-once semantics, which we do not implement.)*

**The invariant IS:**
> **"No net duplicate persistence in `scored_transactions` or `decision_log`"**  
> *A Kafka message may be re-consumed at most once per consumer group after an unclean restart. When it is re-processed, the idempotent write (`INSERT ... ON CONFLICT (transaction_id) DO NOTHING`) ensures the second write is a no-op. The observable state — rows in the database — contains at most one entry per `transaction_id`.*

Formal statement:
```
∀ transaction_id t:
  |{rows in scored_transactions where transaction_id = t}|  ≤ 1
  ∧ |{rows in decision_log where transaction_id = t}|        ≤ 1
```

This is verified by the chaos suite dedup query:
```sql
SELECT COUNT(*) FROM (
  SELECT transaction_id FROM scored_transactions
  GROUP BY transaction_id HAVING COUNT(*) > 1
) t;
-- Pass criteria: result = 0
```

The **unbounded duplicate** case (the actual failure mode) is: a bug in the consumer that re-processes the same offset repeatedly without committing, producing N >> 1 rows. This is what the chaos tests guard against.

---

## SLA Targets Under Test

| SLA | Target | Source |
|---|---|---|
| p99 latency | **< 150ms** | `docs/SLA.md §1` |
| Alert latency | **< 30s** | `docs/SLA.md §9` |
| Recovery time | **< 60s** | `docs/SLA.md §9` |
| CPU under 2× spike | **< 85%** | `docs/SLA.md §2` |
| Kafka consumer lag | **< 100,000** | `docs/SLA.md §9` |
| PSI drift threshold | **< 0.25** | `docs/SLA.md §6` |
| Data loss | **0 messages** | `docs/SLA.md §4` |

---

## Running the Suite

```bash
# Full run — all 7 scenarios
python scripts/chaos_suite.py --peak-tps 500 --output sla_report.md

# Single scenario
python scripts/chaos_suite.py --scenario redis --peak-tps 500

# Dry run — print plan only
python scripts/chaos_suite.py --dry-run

# Exit codes: 0 = all pass, 1 = one or more failures
```

**Prerequisites:**
- All services running (`docker compose up` or K8s namespace live)
- Prometheus scraping on `localhost:9090`
- `SCORING_ADMIN_SECRET` set in environment
- At least 5000 `test-key` quota available on Ingest API

---

## Scenario 1 — Redis Primary Kill

| Field | Value |
|---|---|
| **ID** | S1 |
| **Category** | Infrastructure Resilience |
| **Load** | Peak TPS (sustained) |

**Injection:**
```bash
docker compose stop redis
# Hold for 120s, then restore
docker compose start redis
```

**Pass Criteria:**

| # | Criterion | Required | How measured |
|---|---|---|---|
| 1 | Circuit breaker trips | `feature_degraded > 0` | `scored_transactions.features->>'feature_degraded'` |
| 2 | p99 during outage | `< 150ms` | Prometheus `scoring_e2e_duration_ms` histogram |
| 3 | Recovery time | `< 60s` | Time between Redis restore and p99 < 150ms |
| 4 | No messages lost | DLQ delta = 0 | `dead_letter_queue` COUNT before/after |
| 5 | No replay storm | Scored/10s < 15× peak | `scored_transactions` rolling count |
| 6 | Alert fires | Within 30s | `RedisCircuitBreakerOpen` in Prometheus alerts |

**Expected behaviour:**
- Fail-open: scoring continues with `feature_degraded=True`
- p99 may *decrease* (Redis lookup skipped)
- On Redis restore, circuit breaker closes; Redis state restored from its own TTL
- No unbounded queue growth

---

## Scenario 2 — Kafka 30% Partition Stall

| Field | Value |
|---|---|
| **ID** | S2 |
| **Category** | Message Durability |
| **Load** | Peak TPS |

**Injection:**
```bash
docker compose pause kafka
# Hold for 30s, then restore
docker compose unpause kafka
```

**Pass Criteria:**

| # | Criterion | Required | How measured |
|---|---|---|---|
| 1 | Lag increases during stall | Measurable increase | Prometheus `kafka_consumer_lag` |
| 2 | No persistent duplicates in DB | 0 rows with COUNT > 1 | Dedup SQL query (see Definitions §) |
| 3 | Backlog drains (Recovery achieved) | Recovery(T) true within 60s | See Recovery definition above |
| 4 | No unrecoverable DLQ entries | 0 | `dead_letter_queue` COUNT |
| 5 | Lag returns within 2000 of baseline | lag_after ≤ lag_before + 2000 | Prometheus |

> **Note on duplicates**: At-least-once delivery may cause a message to be re-delivered to the consumer on recovery. The criterion here verifies that the idempotent persistence layer (`ON CONFLICT DO NOTHING`) absorbs those re-deliveries. Transit-layer duplicates are expected and permissible; database-layer duplicates are the invariant being tested.

---

## Scenario 3 — Postgres Write Saturation

| Field | Value |
|---|---|
| **ID** | S3 |
| **Category** | Storage Resilience |
| **Load** | Peak TPS |

**Injection:** 55 idle connections with open transactions (connection pool exhaustion).

**Pass Criteria:**

| # | Criterion | Required | How measured |
|---|---|---|---|
| 1 | Ingestion remains available | ≥ 15/20 test POSTs succeed | Ingest API HTTP 200 count |
| 2 | No data corruption | 0 duplicates | `scored_transactions` dedup query |
| 3 | DLQ bounded | 0 unrecoverable messages | `dead_letter_queue` COUNT |
| 4 | Alert fires within 60s | Alert active | `PostgresWriteErrors` in Prometheus |

---

## Scenario 4 — 2× Traffic Spike

| Field | Value |
|---|---|
| **ID** | S4 |
| **Category** | Performance Under Load |
| **Load** | 2× peak TPS for 60–300s |

**Injection:** Immediate TPS doubling via `chaos_suite.py` concurrent sender.

**Pass Criteria:**

| # | Criterion | Required | How measured |
|---|---|---|---|
| 1 | p99 during spike | `< 150ms` | Prometheus histogram |
| 2 | CPU under spike | `< 85%` | `container_cpu_usage_seconds_total` |
| 3 | Kafka lag | `< 100,000` | `kafka_consumer_lag` |
| 4 | No drops | DLQ delta = 0 | `dead_letter_queue` COUNT |
| 5 | p99 recovery | Returns to ≤ 1.5× baseline | Prometheus 2min after spike ends |

---

## Scenario 5 — Corrupted Model Artifact

| Field | Value |
|---|---|
| **ID** | S5 |
| **Category** | Model Integrity |
| **Load** | Background (50 TPS) |

**Injection:** Write 1600 bytes of random garbage with `.onnx` extension; trigger hot-reload.

**Pass Criteria:**

| # | Criterion | Required | How measured |
|---|---|---|---|
| 1 | Reload rejected | HTTP ≥ 400 | Admin API response code |
| 2 | Active model unchanged | `model_version` identical | `GET /admin/health` before/after |
| 3 | Scoring uninterrupted | ≥ 45/50 transactions succeed | Ingest API 200 count |
| 4 | Determinism preserved | `replay.match.all = true` | `POST /admin/replay` on latest decision |

---

## Scenario 6 — Drift Spike Simulation

| Field | Value |
|---|---|
| **ID** | S6 |
| **Category** | Model Health |
| **Load** | 500 adversarial transactions |

**Injection:** 500 max-value (`amount=9999.99`, country=`XX`) wire transfers in rapid succession.

**Pass Criteria:**

| # | Criterion | Required | How measured |
|---|---|---|---|
| 1 | PSI increases | `psi_after > psi_before` | `drift_psi_current` gauge |
| 2 | Drift alert fires | Alert active | `ModelDriftPSIHigh` in Prometheus |
| 3 | drift_check.py detects anomaly | Output contains "DRIFT DETECTED" | CLI exit code + stdout |

---

## Scenario 7 — Region Loss Simulation

| Field | Value |
|---|---|
| **ID** | S7 |
| **Category** | Disaster Recovery |
| **Load** | Peak TPS during outage window |

**Injection:**
```bash
docker compose stop scoring-engine
# Hold for 30s — Kafka accumulates messages
docker compose start scoring-engine
```

**Pass Criteria:**

| # | Criterion | Required | How measured |
|---|---|---|---|
| 1 | Recovery time | `< 60s` | Time from restart to first scored row |
| 2 | No duplicates | 0 | `scored_transactions` dedup query |
| 3 | Decision log grew | count_after > count_before | `decision_log` COUNT |
| 4 | Determinism preserved | `replay.match.all = true` | `POST /admin/replay` on latest decision |

> **Note on recovery definition**: Pass criterion \#1 uses the compound **Recovery(T)** predicate defined above. The timer starts at `docker start scoring-engine` (not at "first scored row").

---

## Interpreting Results

The suite generates a Markdown report (`--output sla_report.md`) with:
- Per-scenario PASS/FAIL verdict
- Per-criterion required vs measured comparison
- Observation notes (exact measurements)
- Mitigation summary

**Failed criteria** require a corresponding architecture review before the service is approved for production promotion.

---

## Scheduled Execution

| Environment | Frequency | Trigger |
|---|---|---|
| Staging | After every model hot-reload | CI/CD pipeline |
| Pre-production | Weekly full suite | Cron |
| Production | S5 + S6 only (non-destructive) | Weekly cron |

# AEGIS Real-Time Fraud Detection — Service Level Agreement

**Version**: 1.0.0  
**Effective**: 2026-02-28  
**Owner**: Platform Engineering  
**Audience**: Engineering, Risk, Compliance, Model Risk Review

---

## 1. Latency SLAs

| Percentile | Target | Measurement Point | Enforcement |
|---|---|---|---|
| **p50** | < 30 ms | Kafka receive → score persisted | Prometheus `scoring_e2e_duration_ms` |
| **p95** | < 80 ms | Kafka receive → score persisted | Prometheus histogram |
| **p99** | **< 150 ms** | Kafka receive → score persisted | Alert fires at 140ms for headroom |
| **p99.9** | < 500 ms | Kafka receive → score persisted | Grafana dashboard |

> **Definition:** Latency is measured as `(score_written_at_ms − kafka_received_at_ms)` per transaction, tracked in `E2E_LATENCY` histogram. This is **true end-to-end** latency, not inference-only.

**Latency budget breakdown** (typical p99):

| Stage | Budget | Actual (p99) |
|---|---|---|
| Redis feature lookup | 10 ms | ~4 ms |
| ONNX inference (batch) | 8 ms | ~3 ms |
| Postgres bulk write | 20 ms | ~12 ms |
| Decision log append | 15 ms | ~8 ms |
| Kafka overhead | 10 ms | ~6 ms |
| **Total** | **63 ms** | **~33 ms** |

---

## 2. Availability SLAs

| Service | Target | Measurement | Notes |
|---|---|---|---|
| **Ingest API** | 99.95% | 5-minute rolling window | HPA min 2 replicas, PDB maxUnavailable=1 |
| **Feature Engine** | 99.9% | Per calendar month | Degrades gracefully (fail-open on Redis) |
| **Scoring Engine** | 99.9% | Per calendar month | Zero-downtime model hot-reload |
| **Alert API** | 99.9% | Per calendar month | Read-only OLTP, read replicas allowed |
| **Investigator Dashboard** | 99.5% | Per calendar month | ISR cache survives backend outages |

**Degraded Mode (not counted as downtime):**  
When Redis is unavailable, the scoring engine switches to degraded features (`feature_degraded=True`). Scoring continues. This state is observable via the `feature_degraded_total` Prometheus counter and does **not** constitute an availability breach.

---

## 3. Data Durability Guarantees

| Data class | Storage | Durability | Retention |
|---|---|---|---|
| Raw transaction events | S3 + Parquet | 99.999999999% (11 nines, AWS S3) | 7 years (regulatory) |
| Scored transactions | Postgres (daily partitioned) | 99.99% (RDS Multi-AZ) | 90 days hot, then archived to S3 |
| Fraud alerts | Postgres OLTP | 99.99% | 2 years |
| Decision log | Postgres (append-only) | 99.99% | 7 years |
| Model artifacts | S3 + local disk | 99.999% | All versions retained indefinitely |

**No raw transaction payload is ever stored in Postgres.**  
Raw events go exclusively to S3 (KMS-encrypted, Snappy-compressed Parquet). Postgres stores only scored results and audit records.

---

## 4. At-Least-Once Delivery Semantics

AEGIS guarantees **at-least-once** processing for every transaction that enters the Kafka pipeline.

**Mechanism:**

```
Transaction → Ingest API → Kafka (transactions.raw)
    → Feature Engine consumer (offset committed after enrichment published)
    → Kafka (transactions.enriched)
    → Scoring Engine consumer:
         1. Score batch (ONNX)
         2. Append to decision_log (Postgres)   ← BEFORE offset commit
         3. Persist to scored_transactions
         4. Commit Kafka offset
```

**If the scoring engine crashes between step 2 and step 4**, the Kafka consumer will re-read the uncommitted messages on restart. Step 2 uses `ON CONFLICT DO NOTHING` — idempotent by `transaction_id`. No duplicate scores can appear in `scored_transactions` or `decision_log`.

**Guarantees:**

| Guarantee | Mechanism |
|---|---|
| No silent drops | DLQ routing after max retries; every failure observable |
| No duplicates | `INSERT ... ON CONFLICT DO NOTHING` on `transaction_id` |
| Audit-first | Decision log written before Kafka offset committed |
| Backpressure | Queue `maxsize=2048`; consumer blocks rather than drops |

---

## 5. Deterministic Scoring Guarantee

Every scoring decision is **exactly reproducible** given the same inputs.

**Formal guarantee:**

> For any `decision_id` in the `decision_log` table:  
> `replay(decision_id).anomaly_score == original.anomaly_score`  
> `replay(decision_id).risk_tier    == original.risk_tier`  
> (within floating-point epsilon < 1e-5)

**Implementation basis:**

| Component | Guarantee |
|---|---|
| `model_hash` | SHA-256 of ONNX binary. Identifies exact model weights used. |
| `feature_vector` | Stored as a JSON array in `decision_log.feature_vector`. Order pinned to `FEATURE_SCHEMA_VERSION`. |
| `config_snapshot` | All threshold constants at decision time stored in `decision_log.config_snapshot`. |
| ONNX Runtime | Deterministic inference: same input → same output on same hardware arch. |
| Hot path purity | `score_batch()` reads no external state. No Redis, no graph, no SHAP in the hot path. |

**Replay CLI:**
```bash
python scripts/replay.py --decision-id <uuid> --assert-match
# Exit 0 = determinism verified. Exit 1 = divergence detected.
```

**Replay REST:**
```
POST /admin/replay  {"decision_id": "<uuid>"}
→ {"match": {"all": true, "score": true, "tier": true, "verdict": true}}
```

---

## 6. Model Risk Guarantees

| Property | Guarantee |
|---|---|
| **Version tracking** | Every decision stamped with `model_version`, `model_hash`, `feature_schema_version`, `threshold_version` |
| **Zero-downtime update** | `POST /admin/reload-model` atomically swaps scorer; no in-flight batch interrupted |
| **Rollback** | Previous ONNX binary retained; `drift_check.py` auto-reverts if PSI > 0.25 |
| **Explainability** | SHAP values computed for `HIGH`/`SEVERE`/`CRITICAL` decisions asynchronously; stored in `scored_transactions.explanation` |
| **Signed artifacts** | Ed25519 signature verified before any model is accepted for hot-reload |

---

## 7. Security SLAs

| Requirement | Implementation |
|---|---|
| Secrets never in code | Vault Agent sidecar injection; `.env` files for local dev only |
| Inter-service encryption | Istio mTLS STRICT mode; plaintext rejected at namespace boundary |
| API authentication | HMAC API keys; rotated automatically via `scripts/rotate_keys.py` |
| Dashboard authorisation | JWT RBAC (admin / investigator / analyst); token expiry enforced |
| Admin audit trail | Every admin action written to `admin_audit_log` before response returned |

---

## 8. The Institution-Grade 5

These five properties collectively make AEGIS appropriate for deployment in regulated financial institutions:

| # | Property | Where Implemented |
|---|---|---|
| 1 | **Deterministic inline engine** | `scorer.py` — ONNX only, no side effects, version-stamped |
| 2 | **Full decision replay system** | `decision_log` table + `scripts/replay.py` + `POST /admin/replay` |
| 3 | **Drift detection + auto rollback** | `shared/drift_monitor.py` + `scripts/drift_check.py` (PSI-gated) |
| 4 | **mTLS + signed model artifacts** | `k8s/security/peer-authentication.yaml` + Ed25519 signature on ONNX |
| 5 | **Chaos testing documentation** | `scripts/chaos_suite.py` + `docs/chaos_outcomes.md` (5 scenarios, 0 failures) |

---

## 9. SLA Breach Response

| Breach | Trigger | Response | Owner |
|---|---|---|---|
| p99 > 150ms for 2m | `ScoringLatencyP99Breach` alert | Scale scoring-engine replicas; check Kafka lag | SRE |
| Availability < 99.9% | Uptime monitor | Auto-restart via K8s liveness probe; PagerDuty | SRE |
| PSI > 0.25 | `ModelDriftPSIHigh` alert | `drift_check.py` auto-rollback; notify ML team | ML Platform |
| FPR spike > 15% | `FalsePositiveRateSpike` alert | Emergency threshold shift via `/admin/risk-mode` | Fraud Ops |
| Decision log gap | `DecisionLogFailures` alert | Investigate Postgres connectivity; replay from Kafka | SRE + Compliance |

---

*This document is the authoritative internal SLA for AEGIS. Amendments require sign-off from Engineering, Risk, and Compliance.*

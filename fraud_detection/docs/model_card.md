# AEGIS Model Card — LightGBM + IsolationForest Ensemble v2.0.0

**Status**: Pending real-data training  
**Model Risk Review**: Required before production use  
**Model Type**: Supervised binary classifier + unsupervised anomaly ensemble  
**Feature Schema**: v2.0.0 (30 features)  
**Last Updated**: 2026-03-02

---

## 1. Model Purpose

AEGIS detects fraudulent financial transactions in real-time using a two-model ensemble:

| Component | Type | Purpose |
|---|---|---|
| **LightGBM** (primary, α=0.70) | Supervised binary classifier | Classifies fraud vs. legitimate with labeled historical data |
| **IsolationForest** (secondary, α=0.30) | Unsupervised anomaly | Catches novel fraud patterns not seen in training labels |

**Ensemble score** = `0.70 × LightGBM_prob + 0.30 × IsolationForest_normalized`

---

## 2. Intended Use

| Use Case | Appropriate? |
|---|---|
| Real-time transaction fraud scoring | ✅ Yes (p99 < 150ms SLA) |
| Batch fraud investigation | ✅ Yes |
| Credit risk scoring | ❌ No — different label definition |
| AML transaction monitoring | ⚠ Partial — supplement with rule-based |
| Know Your Customer (KYC) | ❌ No |

**Population**: Transactions processed by the subscribing institution. Model is NOT appropriate for use on populations outside the training distribution.

---

## 3. Feature Vector (v2.0.0)

30 features across 5 categories:

| Category | Count | Examples |
|---|---|---|
| Velocity / time-windowed | 8 | tx_count_1m, tx_amount_sum_1h |
| Amount anomaly | 4 | amount_z_score_user_30d, amount_vs_user_max_1h |
| Behavioural baseline | 6 | user_lifetime_tx_count, user_fraud_rate_90d |
| Temporal & geographic | 6 | hour_sin/cos, country_risk_score (FATF), cross_border |
| Graph / network topology | 6 | beneficiary_pagerank, hop_distance_from_known_fraud |

> [!IMPORTANT]
> Feature order is the determinism contract for `FEATURE_SCHEMA_VERSION = "2.0.0"`.
> Any reordering requires a version bump and replay system migration.

---

## 4. Training Data Requirements

| Requirement | Minimum | Recommended |
|---|---|---|
| Historical transactions | 500,000 rows | 2M+ rows |
| Labeled fraud events | 5,000 | 20,000+ |
| Lookback window | 6 months | 12+ months |
| Label source | Chargebacks / SAR filings | + Fraud ops flags |
| Label timeliness | Available within 90 days | Within 30 days |

**Class imbalance handling**: SMOTE-NC applied when fraud rate < 3%. Target post-SMOTE fraud rate: up to 10%.

---

## 5. Performance Targets (Post Real-Data Training)

| Metric | Target | Gate |
|---|---|---|
| AUC-ROC | ≥ 0.95 | ≥ 0.90 (promotion blocked below) |
| Precision at 5% FPR | ≥ 0.75 | ≥ 0.65 |
| KS Statistic | ≥ 0.60 | ≥ 0.50 |
| False Positive Rate | ≤ 3% | ≤ 5% |
| Recall (Fraud Detection Rate) | ≥ 85% | ≥ 75% |

> [!WARNING]
> The current `build_demo_scorer()` in `scorer.py` uses a model trained on **synthetic Gaussian noise**. It must be **replaced before any live transaction is scored**. Use `scripts/retrain.py` with real labeled data.

---

## 6. Champion/Challenger Protocol

A new challenger model is automatically evaluated against the current champion before promotion:

1. **Training**: Weekly (Sunday 02:00 UTC) via `airflow/dags/weekly_retrain_dag.py`
2. **Evaluation**: AUC-ROC, Precision@5%FPR, KS statistic on 20% holdout
3. **Quality gate**: Challenger fails DAG if any metric below threshold
4. **MRR approval**: Email to `model-risk@institution.com` — human must approve
5. **Shadow mode**: 24h live monitoring before full promotion
6. **Auto-rollback**: If live precision drops >5% vs champion during shadow, auto-rollback fires

---

## 7. Drift Monitoring

| Signal | Threshold | Action |
|---|---|---|
| PSI (Population Stability Index) | > 0.25 | Alert + trigger emergency retrain |
| Score mean shift | > 2σ from 30d baseline | Alert |
| False positive rate spike | > 5% above baseline | Alert + potential rollback |
| Precision drop (live) | > 5% vs champion | Auto-rollback |

Monitoring implemented in `shared/drift_monitor.py` with Prometheus metrics and Grafana dashboard.

---

## 8. Limitations & Risks

| Risk | Severity | Mitigation |
|---|---|---|
| Concept drift (fraud patterns change) | High | Weekly retraining + PSI monitoring |
| Label delay (chargebacks take weeks) | Medium | Use early fraud-ops flags as proxy labels |
| Geographic bias (training data skews US/GB) | Medium | FATF country risk score adds baseline signal |
| Cold-start for new merchants | Low | IsolationForest provides anomaly backup |
| Adversarial attacks (synthetic transactions) | Medium | z-score + graph features detect injection |

---

## 9. Model Risk Review Checklist

Before institutional approval, the MRR process requires:

- [ ] Training data lineage documented (source system, extraction date, sampling method)
- [ ] Training data bias assessment (demographic parity across customer segments)
- [ ] Backtesting on historical fraud events (not used in training)
- [ ] Stress testing on adversarial distributions (completed via chaos_suite.py S6)
- [ ] SHAP feature importance reviewed by fraud ops team
- [ ] Threshold calibration: FPR/TPR trade-off presented to business stakeholders
- [ ] Model approval signature from Chief Risk Officer
- [ ] 30-day shadow mode results documented
- [ ] Rollback procedure tested and documented

---

## 10. Version History

| Version | Date | AUC | Notes |
|---|---|---|---|
| lgbm_v2.0.0 | TBD | TBD | First supervised model — pending real data |
| isolation_forest_demo | demo | N/A | Gaussian noise demo — NOT for production |

---

## 11. Responsible Parties

| Role | Responsibility |
|---|---|
| Platform Engineering | Model infrastructure, ONNX export, hot-reload |
| Data Science | Feature engineering, model training, SHAP analysis |
| Fraud Operations | Label quality, threshold calibration, investigation |
| Model Risk | Independent validation, approval gate, ongoing review |
| Compliance | Regulatory reporting, audit trail review |

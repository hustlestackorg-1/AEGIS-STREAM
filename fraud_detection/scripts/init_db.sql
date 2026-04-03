-- PostgreSQL schema for the fraud detection platform.
-- VERSION: 3 — Deterministic Replay System
--
-- CHANGES:
--   v3: Added decision_log table (append-only, no UPDATE/DELETE path)
--   v3: Added model_hash, feature_schema_ver, threshold_version to scored_transactions
--   v2: explanation JSONB + severe tier for scored_transactions and fraud_alerts
--   v1: Initial schema with fraud_alerts + scored_transactions

-- ── scored_transactions ──────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS scored_transactions (
    id                    BIGSERIAL PRIMARY KEY,
    transaction_id        UUID        NOT NULL,
    user_id               TEXT        NOT NULL,
    merchant_id           TEXT        NOT NULL,
    amount                NUMERIC(18,4) NOT NULL,
    currency              CHAR(3)     NOT NULL,
    transaction_type      TEXT        NOT NULL,
    transaction_timestamp TIMESTAMPTZ NOT NULL,
    anomaly_score         FLOAT       NOT NULL,
    is_fraud              BOOLEAN     NOT NULL,
    risk_tier             TEXT        NOT NULL CHECK (risk_tier IN ('low','medium','high','critical','severe')),
    features              JSONB       NOT NULL DEFAULT '{}',
    scoring_latency_ms    FLOAT,
    model_version         TEXT,
    model_hash            TEXT,                -- SHA-256 of ONNX binary
    feature_schema_ver    TEXT,                -- e.g. "1.0.0"
    threshold_version     TEXT,                -- e.g. "1.0.0"
    scored_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    explanation           JSONB,               -- SHAP contributions (async, high/severe)

    CONSTRAINT uq_scored_transaction_id UNIQUE (transaction_id)
);

-- Indexes for scored_transactions
CREATE INDEX IF NOT EXISTS idx_st_user_id      ON scored_transactions (user_id);
CREATE INDEX IF NOT EXISTS idx_st_is_fraud     ON scored_transactions (is_fraud) WHERE is_fraud = TRUE;
CREATE INDEX IF NOT EXISTS idx_st_risk_tier    ON scored_transactions (risk_tier);
CREATE INDEX IF NOT EXISTS idx_st_scored_at    ON scored_transactions (scored_at DESC);
CREATE INDEX IF NOT EXISTS idx_st_tx_ts        ON scored_transactions (transaction_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_st_model_hash   ON scored_transactions (model_hash);


-- ── fraud_alerts ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS fraud_alerts (
    alert_id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    transaction_id        UUID        NOT NULL,
    user_id               TEXT        NOT NULL,
    amount                NUMERIC(18,4) NOT NULL,
    currency              CHAR(3)     NOT NULL,
    risk_tier             TEXT        NOT NULL CHECK (risk_tier IN ('low','medium','high','critical','severe')),
    anomaly_score         FLOAT       NOT NULL,
    alerted_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    reason                TEXT        NOT NULL,
    explanation           JSONB,               -- SHAP contributions (async)

    -- One alert per unique transaction
    CONSTRAINT uq_alert_transaction_id UNIQUE (transaction_id)
);

-- Indexes for fraud_alerts
CREATE INDEX IF NOT EXISTS idx_fa_user_id    ON fraud_alerts (user_id);
CREATE INDEX IF NOT EXISTS idx_fa_risk_tier  ON fraud_alerts (risk_tier);
CREATE INDEX IF NOT EXISTS idx_fa_alerted_at ON fraud_alerts (alerted_at DESC);


-- ── decision_log (append-only, immutable audit trail) ─────────────────────────
--
-- IMMUTABILITY GUARANTEE: No application code ever issues UPDATE or DELETE
-- against this table. Retention is managed via Postgres partitioning (see docs).
-- Every fraud scoring decision is recorded here BEFORE the Kafka offset is committed.
--
CREATE TABLE IF NOT EXISTS decision_log (
    decision_id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    transaction_id        UUID        NOT NULL,
    raw_payload           JSONB       NOT NULL,  -- verbatim RawTransaction at scoring time
    feature_vector        JSONB       NOT NULL,  -- ordered float list per feature_schema_ver
    anomaly_score         FLOAT       NOT NULL,
    risk_tier             TEXT        NOT NULL,
    is_fraud              BOOLEAN     NOT NULL,
    model_hash            TEXT        NOT NULL,  -- SHA-256 of ONNX binary
    model_version         TEXT        NOT NULL,
    feature_schema_ver    TEXT        NOT NULL,
    threshold_version     TEXT        NOT NULL,
    config_snapshot       JSONB       NOT NULL,  -- all threshold constants at decision time
    decided_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    -- One log entry per transaction (idempotent inserts via ON CONFLICT DO NOTHING)
    CONSTRAINT uq_decision_log_tx UNIQUE (transaction_id)
);

-- Indexes for decision_log (replay and audit patterns)
CREATE INDEX IF NOT EXISTS idx_dl_model_hash     ON decision_log (model_hash);
CREATE INDEX IF NOT EXISTS idx_dl_decided_at     ON decision_log (decided_at DESC);
CREATE INDEX IF NOT EXISTS idx_dl_is_fraud       ON decision_log (is_fraud) WHERE is_fraud = TRUE;
CREATE INDEX IF NOT EXISTS idx_dl_risk_tier      ON decision_log (risk_tier);

COMMENT ON TABLE scored_transactions IS 'All transactions scored, fraud or not.';
COMMENT ON TABLE fraud_alerts        IS 'Fraud-positive subset; served by the Alert API.';
COMMENT ON TABLE decision_log        IS 'Immutable append-only audit log. Never update or delete rows.';

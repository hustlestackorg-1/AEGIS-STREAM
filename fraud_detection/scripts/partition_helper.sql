-- Postgres Daily Partitioning for scored_transactions
-- Run this monthly to pre-create partitions for the next 30 days.
-- Partitioned by scored_at (TIMESTAMPTZ) for optimal query performance.

-- Step 1: Convert existing table to partitioned (one-time migration)
-- WARNING: Requires downtime or careful online migration.
-- For new installations, use this schema directly instead of the non-partitioned version.

CREATE TABLE IF NOT EXISTS scored_transactions_partitioned (
    id                    BIGSERIAL,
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
    model_hash            TEXT,
    feature_schema_ver    TEXT,
    threshold_version     TEXT,
    scored_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    explanation           JSONB,
    PRIMARY KEY (id, scored_at)
) PARTITION BY RANGE (scored_at);

-- Covering index — supports Alert API query: WHERE is_fraud=TRUE ORDER BY scored_at DESC
CREATE INDEX IF NOT EXISTS idx_stp_fraud_scored
  ON scored_transactions_partitioned (is_fraud, scored_at DESC)
  WHERE is_fraud = TRUE;

CREATE INDEX IF NOT EXISTS idx_stp_user_scored
  ON scored_transactions_partitioned (user_id, scored_at DESC);

CREATE INDEX IF NOT EXISTS idx_stp_model_hash
  ON scored_transactions_partitioned (model_hash);

-- ── Partition creation helper ─────────────────────────────────────────────────
-- Call this function monthly. It creates daily partitions for the next N days.

CREATE OR REPLACE FUNCTION create_daily_partitions(days_ahead INT DEFAULT 35)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  start_date DATE;
  end_date   DATE;
  part_name  TEXT;
BEGIN
  FOR i IN 0..(days_ahead - 1) LOOP
    start_date := CURRENT_DATE + i;
    end_date   := start_date + 1;
    part_name  := 'scored_transactions_' || TO_CHAR(start_date, 'YYYY_MM_DD');

    EXECUTE format(
      'CREATE TABLE IF NOT EXISTS %I PARTITION OF scored_transactions_partitioned
       FOR VALUES FROM (%L) TO (%L)',
      part_name,
      start_date::TIMESTAMPTZ,
      end_date::TIMESTAMPTZ
    );
  END LOOP;
END;
$$;

-- Call immediately to create next 35 days of partitions:
SELECT create_daily_partitions(35);

-- ── fraud_alerts — OLTP-optimised ─────────────────────────────────────────────
-- Covering index for the most common Alert API queries

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_fa_cover_list
  ON fraud_alerts (alerted_at DESC, risk_tier, user_id)
  INCLUDE (alert_id, transaction_id, amount, anomaly_score, reason);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_fa_user_time
  ON fraud_alerts (user_id, alerted_at DESC)
  INCLUDE (risk_tier, amount, is_fraud)
  WHERE alerted_at > NOW() - INTERVAL '90 days';

-- ── Automatic old partition drop ──────────────────────────────────────────────
-- Drops partitions older than retention_days (default 90).

CREATE OR REPLACE FUNCTION drop_old_partitions(retention_days INT DEFAULT 90)
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE
  cutoff     DATE := CURRENT_DATE - retention_days;
  part_name  TEXT;
  dropped    INT  := 0;
BEGIN
  FOR part_name IN
    SELECT tablename FROM pg_tables
    WHERE tablename LIKE 'scored_transactions_%'
      AND tablename ~ '^scored_transactions_\d{4}_\d{2}_\d{2}$'
      AND TO_DATE(SUBSTRING(tablename FROM 22), 'YYYY_MM_DD') < cutoff
  LOOP
    EXECUTE format('DROP TABLE IF EXISTS %I', part_name);
    dropped := dropped + 1;
  END LOOP;
  RETURN dropped;
END;
$$;

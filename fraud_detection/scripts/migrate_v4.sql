-- PostgreSQL schema update v4 — Risk Controls + Audit Trail
-- Run this as a migration if the database already exists.

-- ── admin_audit_log (append-only) ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS admin_audit_log (
    log_id       UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    action       TEXT        NOT NULL,   -- e.g. "risk_mode_change", "model_reload"
    actor        TEXT        NOT NULL,   -- API key prefix + "…"
    payload      JSONB       NOT NULL,   -- Request body snapshot
    outcome      TEXT        NOT NULL CHECK (outcome IN ('success', 'error')),
    ip_address   TEXT        NOT NULL DEFAULT '',
    logged_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_aal_action    ON admin_audit_log (action);
CREATE INDEX IF NOT EXISTS idx_aal_logged_at ON admin_audit_log (logged_at DESC);
COMMENT ON TABLE admin_audit_log IS 'Immutable append-only audit log for all admin API actions.';

-- ── risk_config_history (point-in-time snapshots) ─────────────────────────
-- Every call to POST /admin/risk-mode appends a row here for full history.
CREATE TABLE IF NOT EXISTS risk_config_history (
    id           BIGSERIAL   PRIMARY KEY,
    config       JSONB       NOT NULL,
    changed_by   TEXT        NOT NULL,
    changed_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
COMMENT ON TABLE risk_config_history IS 'Point-in-time history of every risk mode config change.';

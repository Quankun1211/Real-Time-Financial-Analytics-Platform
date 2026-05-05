-- ═══════════════════════════════════════════════════════════════
-- Real-Time Financial Analytics — PostgreSQL Schema
-- ═══════════════════════════════════════════════════════════════

-- ── Extensions ─────────────────────────────────────────────────
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_trgm";   -- for fast text search

-- ── Raw Transactions ───────────────────────────────────────────
-- Every record consumed from the Kafka `processed_transactions` topic
-- is persisted here after enrichment and validation.
CREATE TABLE IF NOT EXISTS transactions (
    id                  UUID        PRIMARY KEY DEFAULT uuid_generate_v4(),
    transaction_id      VARCHAR(255) UNIQUE NOT NULL,
    user_id             VARCHAR(255) NOT NULL,
    merchant_id         VARCHAR(255) NOT NULL,
    merchant_category   VARCHAR(255) NOT NULL,
    amount              NUMERIC(12, 2) NOT NULL CHECK (amount > 0),
    currency            VARCHAR(8)  NOT NULL DEFAULT 'USD',
    country             VARCHAR(4)  NOT NULL,
    payment_method      VARCHAR(32) NOT NULL,
    status              VARCHAR(16) NOT NULL DEFAULT 'completed',
    is_fraud            BOOLEAN     NOT NULL DEFAULT FALSE,
    fraud_score         NUMERIC(5, 4) NOT NULL DEFAULT 0.0,
    fraud_reasons       TEXT[],                          -- e.g. {"high_amount","velocity"}
    original_ts         TIMESTAMPTZ NOT NULL,            -- timestamp from producer
    processed_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for common query patterns
CREATE INDEX IF NOT EXISTS idx_tx_user       ON transactions (user_id, original_ts DESC);
CREATE INDEX IF NOT EXISTS idx_tx_merchant   ON transactions (merchant_id, original_ts DESC);
CREATE INDEX IF NOT EXISTS idx_tx_ts         ON transactions (original_ts DESC);
CREATE INDEX IF NOT EXISTS idx_tx_fraud      ON transactions (is_fraud) WHERE is_fraud = TRUE;
CREATE INDEX IF NOT EXISTS idx_tx_amount     ON transactions (amount DESC);

-- ── Fraud Alerts ───────────────────────────────────────────────
-- High-priority records that triggered the anomaly detector
CREATE TABLE IF NOT EXISTS fraud_alerts (
    id              UUID        PRIMARY KEY DEFAULT uuid_generate_v4(),
    transaction_id  VARCHAR(255) REFERENCES transactions(transaction_id),
    user_id         VARCHAR(255) NOT NULL,
    alert_type      VARCHAR(255) NOT NULL,   -- e.g. "high_amount", "velocity_breach"
    fraud_score     NUMERIC(5, 4) NOT NULL,
    amount          NUMERIC(12, 2) NOT NULL,
    details         JSONB,
    alerted_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_alert_user  ON fraud_alerts (user_id, alerted_at DESC);
CREATE INDEX IF NOT EXISTS idx_alert_type  ON fraud_alerts (alert_type);

-- ── Aggregated Minute-Level Metrics ───────────────────────────
-- Pre-aggregated by the processor to power the dashboard charts
-- without hitting raw transaction rows every poll.
CREATE TABLE IF NOT EXISTS metrics_minutely (
    bucket          TIMESTAMPTZ NOT NULL,   -- truncated to the minute
    total_volume    NUMERIC(14, 2) NOT NULL DEFAULT 0,
    tx_count        INTEGER     NOT NULL DEFAULT 0,
    fraud_count     INTEGER     NOT NULL DEFAULT 0,
    avg_amount      NUMERIC(12, 2),
    max_amount      NUMERIC(12, 2),
    unique_users    INTEGER     NOT NULL DEFAULT 0,
    PRIMARY KEY (bucket)
);

CREATE INDEX IF NOT EXISTS idx_metrics_bucket ON metrics_minutely (bucket DESC);

-- ── Category Aggregates ────────────────────────────────────────
-- Running totals per merchant category (upserted by processor)
CREATE TABLE IF NOT EXISTS category_stats (
    category        VARCHAR(255) PRIMARY KEY,
    total_volume    NUMERIC(14, 2) NOT NULL DEFAULT 0,
    tx_count        INTEGER     NOT NULL DEFAULT 0,
    fraud_count     INTEGER     NOT NULL DEFAULT 0,
    last_updated    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ── Country Aggregates ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS country_stats (
    country         VARCHAR(4) PRIMARY KEY,
    total_volume    NUMERIC(14, 2) NOT NULL DEFAULT 0,
    tx_count        INTEGER     NOT NULL DEFAULT 0,
    fraud_count     INTEGER     NOT NULL DEFAULT 0,
    last_updated    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ── Helper View: Live Summary ──────────────────────────────────
-- Used by the `/api/summary` endpoint for an instant snapshot
CREATE OR REPLACE VIEW live_summary AS
SELECT
    COUNT(*)                                          AS total_transactions,
    COALESCE(SUM(amount), 0)                          AS total_volume,
    COALESCE(AVG(amount), 0)                          AS avg_transaction,
    COALESCE(MAX(amount), 0)                          AS max_transaction,
    COUNT(*) FILTER (WHERE is_fraud)                  AS fraud_count,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE is_fraud)
        / NULLIF(COUNT(*), 0), 2
    )                                                 AS fraud_rate_pct,
    COUNT(DISTINCT user_id)                           AS unique_users,
    COUNT(DISTINCT merchant_id)                       AS unique_merchants
FROM transactions
WHERE original_ts >= NOW() - INTERVAL '24 hours';

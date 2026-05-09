-- Schema for the fraud-detection pipeline.

CREATE TABLE IF NOT EXISTS alerts (
    alert_id        UUID PRIMARY KEY,
    rule_id         TEXT        NOT NULL,
    customer_id     TEXT        NOT NULL,
    transaction_id  TEXT,
    severity        TEXT        NOT NULL CHECK (severity IN ('low', 'medium', 'high')),
    score           DOUBLE PRECISION NOT NULL,
    detected_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    details         JSONB       NOT NULL DEFAULT '{}'::jsonb,
    -- Idempotency guard: at-least-once delivery cannot create duplicates.
    -- COALESCE handles aggregate alerts (velocity) that span many txn ids.
    CONSTRAINT alerts_dedup_key UNIQUE (rule_id, customer_id, transaction_id)
);

CREATE INDEX IF NOT EXISTS alerts_detected_at_idx ON alerts (detected_at DESC);
CREATE INDEX IF NOT EXISTS alerts_rule_id_idx     ON alerts (rule_id);
CREATE INDEX IF NOT EXISTS alerts_customer_id_idx ON alerts (customer_id);


CREATE TABLE IF NOT EXISTS txn_aggregates (
    window_end TIMESTAMPTZ NOT NULL,
    channel    TEXT        NOT NULL,
    txn_count  BIGINT      NOT NULL,
    PRIMARY KEY (window_end, channel)
);

CREATE INDEX IF NOT EXISTS txn_aggregates_window_idx ON txn_aggregates (window_end DESC);


-- Convenience views for the Grafana dashboard.

CREATE OR REPLACE VIEW alerts_per_minute AS
SELECT
    date_trunc('minute', detected_at) AS minute,
    rule_id,
    severity,
    count(*) AS alert_count
FROM alerts
GROUP BY 1, 2, 3
ORDER BY 1 DESC;


CREATE OR REPLACE VIEW top_risky_customers AS
SELECT
    customer_id,
    count(*)                                       AS alerts_24h,
    sum(CASE WHEN severity = 'high' THEN 1 END)    AS high_alerts_24h,
    array_agg(DISTINCT rule_id)                    AS rules_triggered,
    max(detected_at)                               AS last_alert_at
FROM alerts
WHERE detected_at > now() - interval '24 hours'
GROUP BY customer_id
ORDER BY alerts_24h DESC
LIMIT 50;

-- PostgreSQL schema for the trade anomaly pipeline

CREATE TABLE IF NOT EXISTS trades (
    id          SERIAL PRIMARY KEY,
    trade_id    UUID        NOT NULL UNIQUE,
    symbol      VARCHAR(10) NOT NULL,
    price       NUMERIC(12, 4) NOT NULL,
    volume      BIGINT      NOT NULL,
    exchange    VARCHAR(10),
    event_time  TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS anomaly_alerts (
    id              SERIAL PRIMARY KEY,
    trade_id        UUID        NOT NULL,
    symbol          VARCHAR(10) NOT NULL,
    price           NUMERIC(12, 4) NOT NULL,
    volume          BIGINT      NOT NULL,
    alert_reason    VARCHAR(50),
    z_score_price   NUMERIC(8, 4),
    z_score_volume  NUMERIC(8, 4),
    if_score        NUMERIC(8, 4),
    is_injected     BOOLEAN DEFAULT FALSE,
    alert_time      TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- Indexes for dashboard queries
CREATE INDEX IF NOT EXISTS idx_trades_symbol_time   ON trades (symbol, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_symbol_time   ON anomaly_alerts (symbol, alert_time DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_reason        ON anomaly_alerts (alert_reason);

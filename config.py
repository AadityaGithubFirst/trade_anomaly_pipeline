"""Central configuration for the trade anomaly pipeline."""

# ── Kafka ──────────────────────────────────────────────────────────────────
KAFKA_BROKER       = "localhost:9092"
TOPIC_TRADES       = "raw-trades"
TOPIC_ALERTS       = "anomaly-alerts"
KAFKA_GROUP_ID     = "anomaly-detector"

# ── Simulation ─────────────────────────────────────────────────────────────
SYMBOLS = ["AAPL", "GOOGL", "MSFT", "TSLA", "AMZN", "NVDA", "META"]
TRADE_INTERVAL_MS  = 200          # ms between generated trades
ANOMALY_INJECT_RATE = 0.02        # 2% of trades are injected anomalies

# Base prices per symbol (approximate)
BASE_PRICES = {
    "AAPL": 187.0, "GOOGL": 175.0, "MSFT": 415.0,
    "TSLA": 183.0, "AMZN":  180.0, "NVDA": 875.0, "META": 505.0,
}

# ── Detection thresholds ────────────────────────────────────────────────────
WINDOW_SECONDS      = 60          # tumbling window for rolling stats
ZSCORE_THRESHOLD    = 3.0         # |z| > this → flag
IF_CONTAMINATION    = 0.02        # Isolation Forest contamination rate
IF_RETRAIN_INTERVAL = 1800        # seconds between IF retrains (30 min)
IF_WARMUP_TRADES    = 500         # trades needed before IF activates

# ── PostgreSQL ─────────────────────────────────────────────────────────────
DB_HOST     = "localhost"
DB_PORT     = 5432
DB_NAME     = "trades"
DB_USER     = "pipeline"
DB_PASSWORD = "pipeline_secret"
DB_TABLE_TRADES  = "trades"
DB_TABLE_ALERTS  = "anomaly_alerts"

# ── Dashboard ──────────────────────────────────────────────────────────────
DASH_HOST       = "0.0.0.0"
DASH_PORT       = 8050
DASH_REFRESH_MS = 2000            # dashboard poll interval

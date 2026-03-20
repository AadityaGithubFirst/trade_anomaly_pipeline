# 📈 Real-Time Trade Anomaly Detection — Kafka + Spark Streaming

A production-style streaming data pipeline that ingests simulated stock trade events, processes them in real time with **Apache Spark Structured Streaming**, and flags anomalous trades using statistical and ML-based detectors. Flagged events are persisted to **PostgreSQL** and surfaced via a live dashboard.

---

## 🏗️ Architecture

```
┌─────────────────┐     ┌──────────────┐     ┌────────────────────────┐
│  Trade Producer │────▶│    Kafka     │────▶│  Spark Structured      │
│  (Python sim)   │     │  (broker)    │     │  Streaming             │
└─────────────────┘     └──────────────┘     │  ┌──────────────────┐  │
                                              │  │ Z-Score detector │  │
                                              │  │ Isolation Forest │  │
                                              │  └──────────────────┘  │
                                              └──────────┬─────────────┘
                                                         │
                              ┌──────────────────────────┼────────────┐
                              ▼                          ▼            ▼
                        ┌──────────┐            ┌──────────────┐  ┌────────┐
                        │Postgres  │            │  Alert Log   │  │ Dash   │
                        │(flagged  │            │  (console +  │  │ (live  │
                        │ trades)  │            │   file)      │  │  UI)   │
                        └──────────┘            └──────────────┘  └────────┘
```

---

## 📌 Project Highlights

- **Kafka producer** simulates realistic stock tick data (price, volume, symbol) with injected anomalies
- **Spark Structured Streaming** consumes trades, applies 60-second tumbling windows for rolling stats
- **Dual detection**: Z-score (statistical) + Isolation Forest (ML) — flagged if either fires
- **PostgreSQL sink** for flagged trades with full event metadata
- **Live dashboard** (Plotly Dash) showing trade volume, price feed, and anomaly overlays
- Full **Docker Compose** setup — one command to run the entire stack

---

## 🗂️ Project Structure

```
trade-anomaly-pipeline/
├── producer/
│   ├── trade_producer.py      # Kafka producer — simulates trade feed
│   └── schema.py              # Trade event schema / Avro definition
├── spark/
│   └── streaming_job.py       # Spark Structured Streaming pipeline
├── detection/
│   ├── zscore_detector.py     # Rolling Z-score anomaly detector
│   ├── isolation_forest.py    # Isolation Forest detector (sklearn)
│   └── alert_manager.py       # Alert routing & logging
├── db/
│   ├── init.sql               # PostgreSQL schema
│   └── sink.py                # Write flagged trades to Postgres
├── dashboard/
│   └── app.py                 # Plotly Dash live dashboard
├── tests/
│   ├── test_producer.py
│   └── test_detectors.py
├── docker/
│   └── spark/Dockerfile       # Custom Spark image
├── docker-compose.yml
├── requirements.txt
├── config.py                  # Central config (topics, thresholds, DB)
└── README.md
```

---

## 🚀 Quickstart

### Prerequisites
- Docker & Docker Compose

### Run the full stack

```bash
git clone https://github.com/YOUR_USERNAME/trade-anomaly-pipeline.git
cd trade-anomaly-pipeline

# Start all services (Kafka, Zookeeper, Spark, Postgres, Dashboard)
docker-compose up --build

# In a separate terminal, start the trade producer
docker-compose exec spark python producer/trade_producer.py

# View dashboard
open http://localhost:8050
```

### Run locally (without Docker)

```bash
pip install -r requirements.txt

# Start Kafka & Postgres separately, then:
python producer/trade_producer.py &
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    spark/streaming_job.py
python dashboard/app.py
```

---

## ⚙️ Configuration (`config.py`)

| Parameter | Default | Description |
|---|---|---|
| `KAFKA_BROKER` | `localhost:9092` | Kafka bootstrap server |
| `TOPIC_TRADES` | `raw-trades` | Inbound trade topic |
| `TOPIC_ALERTS` | `anomaly-alerts` | Outbound alert topic |
| `WINDOW_SECONDS` | `60` | Tumbling window size |
| `ZSCORE_THRESHOLD` | `3.0` | Flag if \|z\| > threshold |
| `IF_CONTAMINATION` | `0.02` | Isolation Forest contamination rate |
| `SYMBOLS` | `AAPL,GOOGL,...` | Simulated ticker symbols |

---

## 🔍 Anomaly Detection Logic

### Z-Score (per symbol, rolling 60s window)
```
z = (trade_price - window_mean) / window_std
flag if |z| > 3.0
```

### Isolation Forest
- Features: `price`, `volume`, `price_velocity`, `volume_spike_ratio`
- Trained on first 10 minutes of warm-up data, then applied continuously
- Re-trains every 30 minutes on a sliding window of recent trades

---

## 📊 Sample Anomaly Output

```
[ALERT] 2024-03-15 14:32:07 | AAPL  | price=198.43 | vol=842,000
        z_score=4.21 | if_score=-0.18 | type=PRICE_SPIKE
        window_mean=187.20 | window_std=2.67

[ALERT] 2024-03-15 14:35:19 | TSLA  | price=182.10 | vol=9,200,000
        z_score=1.84 | if_score=-0.31 | type=VOLUME_ANOMALY
        window_mean=183.40 | window_std=4.20
```

---

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| Message broker | Apache Kafka 3.6 |
| Stream processing | Apache Spark 3.5 (Structured Streaming) |
| Detection | scikit-learn (Isolation Forest), NumPy (Z-score) |
| Storage | PostgreSQL 15 |
| Dashboard | Plotly Dash |
| Orchestration | Docker Compose |
| Language | Python 3.11 |

---

## 📈 Future Work

- [ ] Add Flink as an alternative stream processor (benchmark vs Spark)
- [ ] Replace sklearn IF with River (online ML — no batch retraining)
- [ ] Push alerts to Slack via webhook
- [ ] Deploy on AWS (MSK + EMR Serverless + RDS)
- [ ] Add schema registry (Confluent) for Avro serialization

---

## 📄 License

MIT

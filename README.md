# ⬡ Real-Time Financial Analytics Platform

A production-grade, end-to-end streaming analytics pipeline built on Apache Kafka.
Simulates a payment-processor that ingests transactions in real time, applies fraud
detection, aggregates metrics, stores results in PostgreSQL, and visualises everything
in a live React dashboard.

---

## Architecture

```
┌─────────────┐    ┌─────────────────────────────────────────────────┐
│             │    │                  KAFKA CLUSTER                    │
│  Producer   │───▶│  topic: transactions  (3 partitions)             │
│  (Python)   │    │                  │                                │
└─────────────┘    │           ┌──────▼──────┐                        │
                   │           │  Processor  │                        │
                   │           │  (Python)   │                        │
                   │           │             │                        │
                   │           │  • Enrich   │──▶ topic: processed   │
                   │           │  • Fraud AI │──▶ topic: alerts      │
                   │           └──────┬──────┘                        │
                   └──────────────────┼──────────────────────────────┘
                                      │
                              ┌───────▼────────┐
                              │  PostgreSQL     │
                              │  • transactions │
                              │  • fraud_alerts │
                              │  • metrics_min  │
                              │  • category/    │
                              │    country stats│
                              └───────┬─────────┘
                                      │
                              ┌───────▼────────┐
                              │ FastAPI Backend │
                              │  REST + WS      │
                              └───────┬─────────┘
                                      │
                              ┌───────▼────────┐
                              │  React Frontend │
                              │  Dashboard      │
                              └────────────────┘
```

---

## Quick Start (Docker — Recommended)

### Prerequisites
- Docker ≥ 24
- Docker Compose ≥ 2.24
- 4 GB RAM available to Docker

### 1. Clone & configure

```bash
git clone https://github.com/yourname/kafka-analytics.git
cd kafka-analytics

# Review / edit .env (defaults work out of the box)
cat .env
```

### 2. Start everything

```bash
docker compose up --build -d
```

Services start in dependency order:
1. **Zookeeper** → 2. **Kafka** → 3. **kafka-setup** (creates topics) →
4. **PostgreSQL** → 5. **Processor** + **Producer** → 6. **Backend** → 7. **Frontend**

### 3. Wait ~60 seconds for Kafka to be healthy, then open:

| Service       | URL                              |
|---------------|----------------------------------|
| Dashboard     | <http://localhost:3000>          |
| API docs      | <http://localhost:8000/docs>     |
| API redoc     | <http://localhost:8000/redoc>    |
| Kafka broker  | `localhost:29092` (external)     |
| PostgreSQL    | `localhost:5432`                 |

### 4. Watch logs

```bash
# All services
docker compose logs -f

# Individual service
docker compose logs -f producer
docker compose logs -f processor
docker compose logs -f backend
```

### 5. Stop

```bash
docker compose down          # stop but keep volumes
docker compose down -v       # stop and wipe all data
```

---

## Running Services Locally (Development)

If you want to run without Docker (e.g., for rapid iteration):

### Prerequisites
- Python 3.12+
- Node.js 20+
- Running Kafka & PostgreSQL (see below)

### Start Kafka + PostgreSQL only via Docker

```bash
docker compose up -d zookeeper kafka kafka-setup postgres
```

### Backend

```bash
cd backend
pip install -r requirements.txt
DATABASE_URL="postgresql://analytics_user:analytics_pass@localhost:5432/analytics" \
KAFKA_BOOTSTRAP_SERVERS="localhost:29092" \
uvicorn main:app --reload --port 8000
```

### Producer

```bash
cd producer
pip install -r requirements.txt
KAFKA_BOOTSTRAP_SERVERS="localhost:29092" python producer.py
```

### Processor

```bash
cd processing
pip install -r requirements.txt
KAFKA_BOOTSTRAP_SERVERS="localhost:29092" \
DATABASE_URL="postgresql://analytics_user:analytics_pass@localhost:5432/analytics" \
python stream_processor.py
```

### Frontend

```bash
cd frontend
npm install
REACT_APP_API_URL="http://localhost:8000" npm start
```

---

## API Reference

### `GET /api/summary`
24-hour rolling statistics snapshot.

```json
{
  "total_transactions": 14320,
  "total_volume": 1284560.45,
  "avg_transaction": 89.71,
  "max_transaction": 12450.00,
  "fraud_count": 287,
  "fraud_rate_pct": 2.00,
  "unique_users": 198,
  "unique_merchants": 50
}
```

### `GET /api/metrics/timeseries?minutes=60`
Per-minute aggregates for chart rendering.

### `GET /api/metrics/categories`
Cumulative volume per merchant category.

### `GET /api/metrics/countries`
Cumulative volume per country.

### `GET /api/transactions?limit=50&fraud_only=false`
Paginated transaction list.

### `GET /api/alerts?limit=20`
Most recent fraud alerts.

### `WS /ws/live`
WebSocket push — emits every 2 s:
```json
{
  "type": "live_update",
  "transactions": [...],
  "summary": {...}
}
```

---

## Sample Transaction Record (Kafka message)

```json
{
  "transaction_id": "3f7a1e2c-89ab-4def-b012-0123456789ab",
  "user_id": "user_0042",
  "merchant_id": "merchant_017",
  "merchant_category": "electronics",
  "amount": 342.50,
  "currency": "USD",
  "country": "US",
  "payment_method": "credit_card",
  "status": "pending",
  "timestamp": "2025-06-01T14:23:07.831482+00:00"
}
```

After processing:

```json
{
  "...same fields...",
  "status": "completed",
  "is_fraud": false,
  "fraud_score": 0.15,
  "fraud_reasons": ["large_cross_border"],
  "processed_at": "2025-06-01T14:23:07.995112+00:00"
}
```

---

## Fraud Detection — How It Works

The processor applies a **rule-based scoring model** (score 0–1). A transaction
is flagged as fraudulent when its score ≥ 0.50.

| Rule | Trigger | Score |
|------|---------|-------|
| High amount | amount ≥ $5,000 | +0.50 |
| Very high amount | amount ≥ $15,000 | +0.20 |
| Velocity breach | >10 transactions by same user in 60 s | +0.40 |
| High-risk country | BR, IN, NG, UA, RO | +0.15 |
| Large cross-border | country ≠ US & amount > $1,000 | +0.10 |

Thresholds are configurable via `.env`.

---

## Project Structure

```
kafka-analytics/
├── .env                         # Central configuration
├── docker-compose.yml           # Full system orchestration
├── README.md
│
├── kafka-setup/
│   └── create-topics.sh         # One-shot topic initialisation
│
├── database/
│   └── schema.sql               # PostgreSQL schema + indexes + view
│
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── config.py                # Shared config loader
│   └── producer.py              # Realistic transaction simulator
│
├── processing/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── config.py
│   └── stream_processor.py      # Enrichment, fraud detection, aggregation
│
├── backend/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py                  # FastAPI app + WebSocket
│   ├── db/
│   │   └── connection.py        # asyncpg pool
│   ├── models/
│   │   └── schemas.py           # Pydantic response models
│   └── routes/
│       └── analytics.py         # REST endpoints
│
└── frontend/
    ├── Dockerfile
    ├── nginx.conf
    ├── package.json
    └── src/
        ├── App.js
        ├── index.js
        ├── utils/api.js
        ├── hooks/
        │   ├── useWebSocket.js
        │   └── usePolling.js
        ├── components/
        │   ├── KpiCard.jsx
        │   ├── LiveFeed.jsx
        │   └── Card.jsx
        └── pages/
            └── Dashboard.jsx
```

---

## Testing the Pipeline

### Verify Kafka topics exist

```bash
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 --list
```

### Consume raw transactions manually

```bash
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic transactions \
  --from-beginning \
  --max-messages 5
```

### Query the database

```bash
docker exec -it postgres psql -U analytics_user -d analytics -c \
  "SELECT * FROM live_summary;"

docker exec -it postgres psql -U analytics_user -d analytics -c \
  "SELECT merchant_category, tx_count, total_volume FROM category_stats ORDER BY total_volume DESC;"
```

### Hit the API

```bash
curl http://localhost:8000/api/summary | jq
curl http://localhost:8000/api/alerts  | jq
curl "http://localhost:8000/api/metrics/timeseries?minutes=15" | jq
```

---

## Configuration Reference (`.env`)

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka broker address |
| `KAFKA_TOPIC_TRANSACTIONS` | `transactions` | Raw topic |
| `KAFKA_TOPIC_PROCESSED` | `processed_transactions` | Enriched topic |
| `KAFKA_TOPIC_ALERTS` | `fraud_alerts` | Fraud alert topic |
| `KAFKA_NUM_PARTITIONS` | `3` | Partitions per topic |
| `PRODUCER_INTERVAL_MS` | `500` | ms between transactions |
| `FRAUD_AMOUNT_THRESHOLD` | `5000.0` | $ amount flag threshold |
| `FRAUD_VELOCITY_WINDOW_SEC` | `60` | Velocity check window |
| `FRAUD_VELOCITY_MAX_TX` | `10` | Max tx per window |
| `DATABASE_URL` | (see .env) | PostgreSQL DSN |

---

## Extending the Project

- **Add Spark processing**: Replace `stream_processor.py` with a PySpark Structured
  Streaming job reading from Kafka and writing to PostgreSQL via JDBC.
- **Add Faust**: Swap the consumer loop with `@app.agent()` decorated Faust agents for
  a higher-level stream processing DSL.
- **Add Grafana**: Mount a Grafana container against the PostgreSQL source for
  production-grade dashboards.
- **Add Schema Registry**: Wrap messages in Avro with Confluent Schema Registry for
  schema evolution and type safety.
- **Scale producers**: Run multiple producer replicas — Kafka partitioning handles
  fan-in automatically.

---

## License
MIT

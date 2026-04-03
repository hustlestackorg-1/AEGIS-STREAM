# AEGIS Fraud Detection System

## Real-Time Fraud Detection Platform
**Architecture:** Event-driven microservices | **Stack:** FastAPI + Kafka + Redis + Postgres + Prometheus

---

## High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        FRAUD DETECTION PLATFORM                             │
│                                                                             │
│   Client / Simulator                                                        │
│        │                                                                    │
│        ▼                                                                    │
│  ┌─────────────────┐        transactions.raw        ┌───────────────────┐  │
│  │  Transaction    │ ──────────────────────────────► │  Feature Engine   │  │
│  │  Ingestion API  │                                 │  (Redis State)    │  │
│  │  FastAPI :8000  │                                 │  Kafka Consumer   │  │
│  └─────────────────┘                                 └─────────┬─────────┘  │
│                                                                │            │
│                                                  transactions.enriched      │
│                                                                │            │
│                                                       ┌────────▼──────────┐ │
│                                                       │  Scoring Engine   │ │
│                                                       │  IsolationForest  │ │
│                                                       │  Batch: 8ms win   │ │
│                                                       └──────┬─────┬──────┘ │
│                                                              │     │        │
│                                              scores.persisted│     │alerts  │
│                                                              │     │        │
│                                               ┌──────────────▼┐  ┌▼──────┐ │
│                                               │   Postgres    │  │Kafka  │ │
│                                               │  (scored_tx)  │  │alerts │ │
│                                               └──────────────┘  └───┬───┘ │
│                                                                      │     │
│                                                             ┌────────▼───┐  │
│                                                             │  Alert API │  │
│                                                             │  FastAPI   │  │
│                                                             │  :8001     │  │
│                                                             └────────────┘  │
│                                                                             │
│  Prometheus :9090  ◄── all services scrape /metrics                        │
│  Grafana     :3000 ◄── visualises Prometheus data                          │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Service Breakdown

| Service | Port | Role |
|---|---|---|
| `transaction-ingestion` | 8000 | FastAPI. Validates transactions and produces to `transactions.raw`. Rate limited at 1,500 TPS. |
| `feature-engine` | — | Kafka consumer. Computes rolling features via pipelined Redis sorted sets. Publishes `transactions.enriched`. |
| `scoring-engine` | — | Kafka consumer. Batches 8ms windows of enriched transactions through IsolationForest. Persists scores to Postgres, publishes alerts. |
| `alert-api` | 8001 | FastAPI. Serves fraud alerts from Postgres with filtering and pagination. |

---

## Project Structure

```
fraud_detection/
├── docker-compose.yml
├── shared/
│   ├── models.py              # Canonical domain models (all services)
│   └── kafka_client.py        # Shared Kafka producer/consumer factory
├── services/
│   ├── transaction-ingestion/
│   │   ├── Dockerfile
│   │   ├── requirements.txt
│   │   └── app/
│   │       ├── application/ingestion_service.py
│   │       └── infrastructure/api.py
│   ├── feature-engine/
│   │   ├── Dockerfile
│   │   ├── requirements.txt
│   │   ├── main.py
│   │   ├── app/
│   │   │   ├── application/feature_service.py
│   │   │   └── infrastructure/redis_store.py
│   │   └── tests/test_feature_service.py
│   ├── scoring-engine/
│   │   ├── Dockerfile
│   │   ├── requirements.txt
│   │   ├── main.py
│   │   ├── app/
│   │   │   ├── domain/scorer.py
│   │   │   ├── application/scoring_service.py
│   │   │   └── infrastructure/persistence.py
│   │   └── tests/test_scorer.py
│   └── alert-api/
│       ├── Dockerfile
│       ├── requirements.txt
│       └── app/
│           ├── application/alert_service.py
│           └── infrastructure/api.py
├── monitoring/
│   ├── prometheus.yml
│   └── alert_rules.yml
└── scripts/
    ├── init_db.sql
    └── simulator.py
```

---

## Prerequisites

- Docker Desktop ≥ 24.0
- Docker Compose v2
- Python 3.11+ (for running the simulator locally)

---

## Deployment Instructions

### 1. Clone and Navigate

```bash
cd "C:\Users\Abigail Njeri\Desktop\AEGIS STREAM\fraud_detection"
```

### 2. Build and Start All Services

```bash
docker compose up --build -d
```

This will:
1. Start Kafka in KRaft mode (no Zookeeper dependency)
2. Create 4 Kafka topics with 12 partitions each
3. Start Redis with 512MB LRU eviction
4. Start Postgres and run `init_db.sql` to create tables
5. Build and start all 4 Python microservices
6. Start Prometheus and Grafana

### 3. Verify Services Are Healthy

```bash
docker compose ps
```

All services should show `healthy` or `running`.

```bash
# Check ingestion API
curl http://localhost:8000/health

# Check alert API
curl http://localhost:8001/health
```

### 4. Send a Test Transaction

```bash
curl -X POST http://localhost:8000/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "user-001",
    "merchant_id": "merch-42",
    "amount": 150.00,
    "currency": "USD",
    "transaction_type": "purchase",
    "channel": "web",
    "merchant_country": "US",
    "user_country": "US"
  }'
```

### 5. Query Fraud Alerts

```bash
# All alerts
curl "http://localhost:8001/alerts"

# Filter by risk tier
curl "http://localhost:8001/alerts?risk_tier=critical&limit=20"

# Filter by user
curl "http://localhost:8001/alerts?user_id=user-001"
```

### 6. Run the Load Test

```bash
# Install simulator dependencies
pip install httpx

# Run at 750 TPS for 60 seconds
python scripts/simulator.py --tps 750 --duration 60

# Run at full 1000 TPS for 30 seconds
python scripts/simulator.py --tps 1000 --duration 30
```

### 7. View Metrics

- **Prometheus**: http://localhost:9090
- **Grafana**: http://localhost:3000 (admin / fraud_admin)

Example Prometheus queries:
```promql
# p99 scoring latency
histogram_quantile(0.99, rate(scoring_inference_duration_seconds_bucket[2m]))

# Ingestion throughput
rate(ingestion_transactions_total[1m])

# Fraud rate
rate(scoring_fraud_alerts_total[5m]) / rate(scoring_transactions_total[5m])
```

---

## Running Unit Tests

```bash
# Feature Engine tests (no external dependencies)
cd services/feature-engine
pip install pytest pytest-asyncio aiokafka redis pydantic
pytest tests/ -v

# Scoring Engine tests
cd services/scoring-engine
pip install pytest scikit-learn numpy pydantic
pytest tests/ -v
```

---

## Scaling to 10,000 TPS

Refer to the full SRE Scaling Audit located at:
`.gemini/antigravity/brain/<conversation-id>/sre_scaling_audit.md`

**Quick scaling reference:**

| Action | When | Expected Impact |
|---|---|---|
| Add scoring replicas | Consumer lag > 1,000 | Linear throughput increase |
| Enable model batching | p99 > 80ms | 10-20x inference throughput |
| Increase Kafka partitions to 30 | Today, pre-emptively | Supports 10k TPS headroom |
| Deploy ONNX Runtime scorer | p99 still > 80ms | 3-5x inference speed |
| Redis Cluster | ops/sec > 80k/s | Horizontal state scaling |

---

## API Reference

### `POST /transactions` — Ingest Transaction

**Request Body:** `RawTransaction` schema (see `shared/models.py`)
**Response:** `{"transaction_id": "...", "status": "accepted"}`
**Status:** 202 Accepted (async processing)
**Rate Limit:** 1,500 req/sec

### `GET /alerts` — List Fraud Alerts

**Query params:**
- `risk_tier`: `low | medium | high | critical`
- `user_id`: string
- `since`: ISO 8601 datetime
- `limit`: 1-500 (default 50)
- `offset`: int (default 0)

**Response:**
```json
{
  "items": [...],
  "total": 142,
  "limit": 50,
  "offset": 0
}
```

---

## Trade-Off Decisions

| Decision | Rationale |
|---|---|
| **Two separate Kafka topics** (raw + enriched) | Clean service boundary; feature-engine can scale independently of ingestion TPS |
| **8ms batch window** in scoring engine | Amortises IsolationForest per-call overhead 10-20x at cost of ≤8ms added latency |
| **Fail-open on Redis** | Scoring continues with default features; `feature_degraded=true` allows downstream discounting |
| **asyncpg over psycopg2** | Native async driver; no threading overhead; `executemany` for batch inserts |
| **User-keyed Kafka messages** | Ensures all messages for a user land on the same partition, enabling future stateful stream joins |
| **IsolationForest initially** | Ships fast; zero label requirement; easily replaced with ONNX model without API contract change |

---

## Stopping All Services

```bash
docker compose down -v
```

The `-v` flag removes volumes (clears Postgres data and Prometheus TSDB).
Omit `-v` to retain data across restarts.

### IoTDB ML Scheduler

Production-ready orchestrator that routes IoTDB queries to cloud, edge, or hybrid execution. It uses an ML service (ml-service) to predict latency, cost, and energy, and returns a recommended plan with structured steps. If an edge node is unsuitable, a cooperative handover to cloud is attempted to ensure seamless availability.


## Features

- Intelligent scheduling: choose cloud/edge/hybrid with ML predictions and engineered features
- Hybrid execution: partial aggregation on edges with final aggregation on cloud
- High availability: automatic cooperative handover to cloud when an edge is unsuitable
- Observability: Prometheus metrics, health and readiness probes
- Degraded mode: runs without a model by falling back to heuristics
- Hot reload: switch to the latest model via `/reload` without service restarts


## Quick Start

```bash
# 1) Start core services (Docker Compose)
docker compose up -d

# 2) Health checks
curl http://localhost:8000/health     # Orchestrator
curl http://localhost:8001/health     # ml-service (example host port)

# 3) Send a query (auto plan selection)
curl -X POST http://localhost:8000/schedule_query \
  -H "Content-Type: application/json" \
  -d '{"sql_query":"SELECT COUNT(*) FROM root.** WHERE time > now() - 30m","system_metrics":{}}'
```


## Repository Layout

```
.
├─ orchestrator/
│  ├─ app/
│  │  ├─ main.py
│  │  ├─ feature_engineer_optimized.py
│  │  └─ feature_engineering/
│  ├─ Dockerfile
│  └─ requirements.txt
├─ ml-service/
│  ├─ app/
│  │  ├─ main.py
│  │  ├─ feature_pipeline.py
│  │  └─ calibration.py
│  ├─ train_model.py
│  ├─ Dockerfile
│  └─ requirements.txt
├─ edge-agent/
├─ schemas/
└─ docker-compose.yml
```


## How It Works

1. Client sends SQL → Orchestrator parses and enumerates candidate plans (cloud/edge/hybrid)
2. Orchestrator extracts static/plan/env/history features → calls ml-service
3. ml-service predicts latency/cost/energy → returns a recommended plan (with structured steps)
4. Orchestrator applies SLO gate, rules, and epsilon-greedy exploration → executes and logs feedback for training
5. If an edge is unsuitable (high load/low memory/high latency/backoff), cooperative handover and cloud fallback ensure availability


## Environment Variables (excerpt)

- Orchestrator
  - `ML_SERVICE_URL` (default `http://ml-service:8000`)
  - `EDGE_NODE_LIST` (e.g., `edge1,edge2`)
  - `COOP_SERVICE_URL` (optional cooperative operator)
  - `EDGE_MAX_CPU_PCT_FOR_QUERY`, `EDGE_MAX_MEM_PCT_FOR_QUERY`
  - `EDGE_MIN_MEMORY_AVAILABLE_MB`, `EDGE_MAX_NET_LAT_MS`
- ml-service
  - `MODELS_DIR` (default `/app/models`)
  - Training knobs: `FAST_TRAIN`, `OPTUNA_TRIALS`, `CV_FOLDS`, `LGBM_N_JOBS`, etc.


## Contributing

PRs are welcome. Please include:
- Motivation and summary of changes
- Impact on APIs/deployments
- Minimal verification steps (curl examples/screenshots)

Use GitHub Issues for bugs and feature requests. Templates are in `.github/`.


## License

No license file is included. If you plan to open-source, add a suitable LICENSE (e.g., Apache-2.0/MIT).


---

### Architecture & Data Flow

Core components:

- Orchestrator: receives SQL, generates candidate plans, extracts features, calls ML, decides and executes, records feedback
- ML Service: loads/hot-reloads models, predicts metrics for each plan, returns a recommended plan with steps
- Edge Agent: reports runtime metrics from edge nodes (CPU/memory/network/IO)

#### Data Flow
```
Client → Orchestrator → Feature Engineering → ML Service → Recommendation
                           ↑                                   ↓
                      Env/History Metrics ← Edge Agent     Execute Plan
                                                       ↘  Feedback (Perf Log)
```

#### Plans & Decision
- Candidates: `cloud`, `edge` (`edgeN`), `hybrid`
- Decision inputs: ML predictions (latency/cost/energy → score), SLO gate, rules, epsilon-greedy exploration, short-term decision cache
- Hybrid: `partial_aggregate` on edges + `final_aggregate` on cloud

#### Availability: Cooperative Handover & Fallback
- Suitability checks for edges (CPU/memory/network/backoff)
- If unsuitable and `COOP_SERVICE_URL` is set, attempt cooperative handover; always fall back to cloud to ensure success
- Step-level checks also applied during execution

#### Observability
- Orchestrator: `/health`, `/ready`, `/metrics` (Prometheus)
- ML Service: `/health` (degraded if no model), `/metrics`

#### Training & Hot Reload
- `ml-service/train_model.py` builds a dataset from IoTDB logs; supports `FAST_TRAIN=1` and Optuna tuning
- Artifacts saved to `models/`; ml-service hot-reloads via `POST /reload`


---

### API Reference (summary)

JSON everywhere; ports follow docker-compose (e.g., orchestrator=8000, ml-service=8001).

- Orchestrator
  - `POST /schedule_query`: submit SQL; returns execution location/time/results
  - `POST /metrics/edge`: edge runtime metrics
  - `GET /health | /ready | /metrics`: health, readiness, Prometheus metrics
- ML Service
  - `POST /predict`: predictions per plan and a recommended plan
  - `POST /reload`: hot reload latest model
  - `GET /health | /metrics`: health and metrics (degraded if no model)


---

### Deploy (summary)

Prereqs: Docker and Docker Compose; IoTDB optional for training.

```bash
docker compose up -d
docker compose ps
docker compose build --no-cache
```

Configuration (excerpt):
- Orchestrator: `ML_SERVICE_URL`, `EDGE_NODE_LIST`, `COOP_SERVICE_URL`, `EDGE_MAX_CPU_PCT_FOR_QUERY`, `EDGE_MAX_MEM_PCT_FOR_QUERY`, `EDGE_MIN_MEMORY_AVAILABLE_MB`, `EDGE_MAX_NET_LAT_MS`
- ML Service: `MODELS_DIR`, training: `FAST_TRAIN`, `OPTUNA_TRIALS`, `CV_FOLDS`, `LGBM_N_JOBS`

Train & hot reload:
```bash
python ml-service/train_model.py
curl -X POST http://localhost:8001/reload
```

Production tips:
- Resource limits and reservations
- Scrape `/metrics` to Prometheus and alert on errors/latency/model availability
- Configure cooperative handover and thresholds
- Secure endpoints behind a gateway/auth


---

### Commands Cheat Sheet

Contents
- Start/Stop
- Train & Deploy (ml-service)
- Health & Metrics
- Send Query (Scheduling)
- Edge Metrics (Edge Agent)
- Environment Variables
- Ports & Networking
- Ops & Troubleshooting

#### Start/Stop
```bash
docker compose up -d
docker compose logs -f orchestrator
docker compose logs -f ml-service
docker compose down
docker compose ps
docker compose build --no-cache
docker compose restart orchestrator
docker compose restart ml-service
```

#### Train & Deploy (ml-service)
```bash
python ml-service/train_model.py
FAST_TRAIN=1 python ml-service/train_model.py
curl -X POST http://localhost:8000/reload
curl http://localhost:8001/health
```

#### Health & Metrics
```bash
curl http://localhost:8000/health
curl http://localhost:8000/ready
curl http://localhost:8000/metrics
curl http://localhost:8001/health
curl http://localhost:8001/metrics
```

#### Send Query (Scheduling)
```bash
curl -X POST http://localhost:8000/schedule_query \
  -H "Content-Type: application/json" \
  -d '{
        "sql_query": "SELECT COUNT(*) FROM root.** WHERE time > now() - 30m",
        "system_metrics": {}
      }'

curl -X POST http://localhost:8000/schedule_query \
  -H "Content-Type: application/json" \
  -d '{
        "sql_query": "SELECT AVG(temperature) FROM root.** WHERE time > now() - 6h",
        "system_metrics": {},
        "force_plan": "cloud"
      }'
```

#### Edge Metrics (Edge Agent)
```bash
curl -X POST http://localhost:8000/metrics/edge \
  -H "Content-Type: application/json" \
  -d '{
        "node_id": "edge1",
        "cpu_utilization": 42.0,
        "memory_utilization": 55.0,
        "memory_available_mb": 1024,
        "network_bandwidth_mbps": 100,
        "network_latency_ms": 12,
        "network_utilization": 0.2,
        "io_read_mb_s": 10,
        "io_write_mb_s": 2
      }'
```

#### Environment Variables (excerpt)
- Orchestrator: `ML_SERVICE_URL`, `EDGE_NODE_LIST`, cooperative/thresholds (`COOP_SERVICE_URL`, `EDGE_MAX_*`, `EDGE_MIN_MEMORY_AVAILABLE_MB`, `EDGE_MAX_NET_LAT_MS`)
- ML Service: `MODELS_DIR`, training (`FAST_TRAIN`, `OPTUNA_TRIALS`, `CV_FOLDS`, `LGBM_N_JOBS`)
- Economics: `CLOUD_API_FEE_FIXED`, `CLOUD_API_FEE_PER_MB`

#### Ports & Networking
- Orchestrator: host 8000 (container 8000)
- ML Service: host 8001 (container 8000)
- Edge Agent: per your mapping

#### Ops & Troubleshooting
- Degraded mode: ml-service serves without a model; train and `/reload` to recover
- Edge unsuitable → auto handover to cloud; tune thresholds and configure `COOP_SERVICE_URL`
- Scheduling jitter: check `/metrics` and resources; tune exploration rate and SLO guard
- Prediction issues: check `schema_mismatch_total` and `feature_pipeline_warnings_total`



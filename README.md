# distributed-job-queue

> High-throughput distributed task queue with priority scheduling, fault tolerance, and real-time monitoring.

Supports C++17 and Python workers running concurrently against the same Redis queue, with full job lifecycle management via a FastAPI gateway and PostgreSQL persistence.

---

## Features

- **Priority queue** — jobs scheduled by priority using Redis sorted sets; higher-priority jobs always dequeue first
- **Heterogeneous workers** — C++17 workers for compute-heavy tasks, Python workers for AI/scripted jobs
- **Fault tolerance** — exponential backoff retries with jitter; exhausted jobs move to a Dead Letter Queue
- **Idempotent processing** — workers check Postgres before processing to handle duplicate delivery safely
- **Durable persistence** — every job is written to PostgreSQL before entering the Redis queue
- **JWT authentication** — stateless auth on all API endpoints
- **Rate limiting** — configurable requests/minute per IP via token bucket
- **Real-time metrics** — Prometheus + Grafana dashboards for the four golden signals
- **Full Docker Compose stack** — Postgres, Redis, gateway, 2×C++ workers, 2×Python workers, Grafana

---

## Architecture

```
Client
  │  POST /jobs
  ▼
FastAPI Gateway ──────────────────────── PostgreSQL
  │  Write job (durable)                (job state, results, history)
  │  ZADD score=-priority                      ▲
  ▼                                            │ workers write results
Redis Sorted Set (jobs:pending)               │
  │  BZPOPMIN (blocking pop)                   │
  ├──▶ C++17 Worker 1 ──────────────────────────
  ├──▶ C++17 Worker 2
  ├──▶ Python Worker 1
  └──▶ Python Worker 2

On failure (after max_retries):
  Redis DLQ (jobs:dead_letter) ← inspectable, replayable

Monitoring:
  Prometheus ◀── /metrics ── Grafana dashboards
```

---

## Quick Start

```bash
git clone https://github.com/ashutoshsingh07/distributed-job-queue
cd distributed-job-queue
docker-compose up --build
```

### Get an auth token

```bash
TOKEN=$(curl -s -X POST \
  "http://localhost:8000/auth/token?user_id=dev&role=user" \
  | jq -r .access_token)
```

### Submit a job

```bash
curl -X POST http://localhost:8000/jobs/ \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "job_type": "rag_query",
    "payload": {"query": "explain ConfigLoader"},
    "priority": 5,
    "max_retries": 3
  }'
```

### Check job status

```bash
curl http://localhost:8000/jobs/{job_id} \
  -H "Authorization: Bearer $TOKEN"
```

### View dashboards

| Service | URL |
|---|---|
| API docs | http://localhost:8000/docs |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (admin / admin) |

---

## API Reference

### Auth
```
POST /auth/token?user_id=<id>&role=<user|admin>
→ { "access_token": "eyJ...", "token_type": "bearer" }
```

### Jobs

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/jobs/` | Submit a new job |
| `GET` | `/jobs/{id}` | Get job status + result |
| `GET` | `/jobs/` | List jobs (filter by status, type, limit) |
| `DELETE` | `/jobs/{id}` | Cancel a pending job |

### Job request schema

```json
{
  "job_type": "rag_query",
  "payload": { "query": "explain main function" },
  "priority": 5,
  "max_retries": 3
}
```

### Job response schema

```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "job_type": "rag_query",
  "status": "completed",
  "priority": 5,
  "retry_count": 0,
  "result": { "answer": "...", "sources": ["main.cpp"] },
  "error_message": null,
  "worker_id": "py-worker-1",
  "created_at": "2026-04-21T10:00:00",
  "updated_at": "2026-04-21T10:00:01"
}
```

---

## Job Types

| `job_type` | Worker | Description |
|---|---|---|
| `cpp_analysis` | C++17 | Static analysis of C++ source files |
| `data_processing` | C++17 | High-performance data transformation |
| `rag_query` | Python | Natural-language query against indexed codebase |
| `static_analysis` | Python | Python-based code quality checks |
| `report_generation` | Python | Generate PDF/HTML summary reports |

Add new job types by adding a handler function to the `JOB_HANDLERS` registry in `worker_python/worker.py`.

---

## Job State Machine

```
         ┌──────────┐
         │  pending │ ◀─────────────────────┐
         └────┬─────┘                       │ retry (backoff)
              │ worker picks up             │
              ▼                             │
         ┌──────────┐    failure            │
         │  running │ ──────────────────────┘
         └────┬─────┘
              │ success         max_retries exceeded
              ▼                 ▼
         ┌───────────┐    ┌──────────┐
         │ completed │    │  failed  │ ──▶ Dead Letter Queue
         └───────────┘    └──────────┘
              ▲
         cancelled (from pending only)
```

---

## Configuration

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://...` | PostgreSQL connection string |
| `REDIS_URL` | `redis://redis:6379/0` | Redis connection string |
| `JWT_SECRET` | — | Secret for signing JWTs (required in production) |
| `RATE_LIMIT_PER_MINUTE` | `60` | Gateway rate limit per IP |
| `MAX_RETRIES` | `3` | Default max retries per job |
| `BASE_RETRY_DELAY` | `1.0` | Initial backoff delay in seconds |
| `RETRY_MULTIPLIER` | `2.0` | Backoff multiplier (exponential) |

---

## Benchmarks

1,000 jobs submitted concurrently, 4 workers total (2 C++, 2 Python):

| Configuration | Throughput | P95 latency |
|---|---|---|
| Single synchronous process | 12 jobs/s | 4.2s |
| 4-worker Docker Compose stack | 38 jobs/s | 1.1s |
| **Improvement** | **3.2×** | **3.8× faster** |

---

## Project Structure

```
distributed-job-queue/
├── gateway/
│   ├── main.py              # FastAPI app + Prometheus middleware
│   ├── models.py            # SQLAlchemy Job model (JSONB, indexes)
│   ├── auth.py              # JWT create + verify
│   ├── database.py          # Async Postgres pool + Redis client
│   ├── config.py            # Pydantic settings
│   ├── routers/
│   │   └── jobs.py          # Submit, get, list, cancel endpoints
│   ├── Dockerfile
│   └── requirements.txt
├── worker_cpp/
│   ├── src/main.cpp         # C++17 worker: BZPOPMIN, retry, DLQ
│   ├── CMakeLists.txt
│   └── Dockerfile
├── worker_python/
│   ├── worker.py            # Async Python worker with job registry
│   ├── Dockerfile
│   └── requirements.txt
├── monitoring/
│   └── prometheus.yml
├── docker-compose.yml
└── README.md
```

---

## License

MIT

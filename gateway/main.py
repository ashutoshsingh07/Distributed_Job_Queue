"""
Distributed Job Queue — FastAPI Gateway

INTERVIEW: System design overview
  ┌─────────────┐    POST /jobs     ┌──────────────┐
  │   Client    │──────────────────▶│ FastAPI GW   │
  └─────────────┘                   │  (this file) │
         │                          └──────┬───────┘
         │ GET /jobs/{id}                  │  Write job
         │ (poll for result)               ▼
         │                          ┌──────────────┐
         │                          │  PostgreSQL  │ ◀─ Workers write results back
         │                          └──────────────┘
         │                                 │  Push to queue
         │                                 ▼
         │                          ┌──────────────┐
         │                          │    Redis     │
         │                          │ (sorted set) │
         │                          └──────┬───────┘
         │                                 │  Pop from queue
         │                                 ▼
         │              ┌──────────────────────────────┐
         │              │       Workers                │
         │              │  ┌─────────┐  ┌───────────┐  │
         │              │  │ C++17   │  │  Python   │  │
         │              │  │ Worker  │  │  Worker   │  │
         └──────────────│  └─────────┘  └───────────┘  │
                        └──────────────────────────────┘
                                    │
                              Dead Letter Queue
                              (Redis key: jobs:dead_letter)
"""
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Histogram, make_asgi_app
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address

from .config import settings
from .database import engine
from .models import Base
from .routers import jobs
from .auth import create_token

# ─── Metrics (Prometheus) ────────────────────────────────────────────────────
# INTERVIEW: The 4 golden signals: Latency, Traffic, Errors, Saturation
# We measure all four here.
REQUEST_COUNT = Counter("http_requests_total", "Total HTTP requests", ["method", "path", "status"])
REQUEST_LATENCY = Histogram("http_request_duration_seconds", "HTTP request latency", ["path"])
JOB_SUBMIT_COUNT = Counter("jobs_submitted_total", "Total jobs submitted", ["job_type"])
JOB_COMPLETE_COUNT = Counter("jobs_completed_total", "Jobs completed", ["job_type", "status"])

limiter = Limiter(key_func=get_remote_address, default_limits=[f"{settings.rate_limit_per_minute}/minute"])


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Create DB tables on startup (idempotent)."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield
    await engine.dispose()


app = FastAPI(
    title="Distributed Job Queue",
    description="High-throughput async job queue with C++17 and Python workers",
    version="1.0.0",
    lifespan=lifespan,
)

# Rate limiting
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# CORS
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

# Prometheus metrics endpoint
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

# Routers
app.include_router(jobs.router)


# ─── Middleware: request metrics ─────────────────────────────────────────────
@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    import time
    start = time.time()
    response = await call_next(request)
    duration = time.time() - start
    REQUEST_COUNT.labels(request.method, request.url.path, response.status_code).inc()
    REQUEST_LATENCY.labels(request.url.path).observe(duration)
    return response


# ─── Health & Auth endpoints ─────────────────────────────────────────────────
@app.get("/health", tags=["system"])
async def health():
    return {"status": "ok", "version": "1.0.0"}


@app.post("/auth/token", tags=["auth"])
async def get_token(user_id: str, role: str = "user"):
    """
    Dev-only: generate a JWT token.
    In production: integrate with your identity provider (Okta, Auth0, etc.)
    """
    token = create_token(user_id, role)
    return {"access_token": token, "token_type": "bearer"}

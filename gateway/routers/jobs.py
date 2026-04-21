"""
Job management endpoints.

INTERVIEW NOTES on API design:

  POST /jobs           - Submit a new job → persists to Postgres → pushes to Redis queue
  GET  /jobs/{id}      - Get job status and result
  GET  /jobs           - List jobs with filtering (status, type, limit)
  DELETE /jobs/{id}    - Cancel a pending job

  Why persist to Postgres AND push to Redis?
    - Redis: fast, pub/sub, workers listen here. But Redis is in-memory —
      data is lost on restart (unless AOF/RDB persistence is enabled).
    - Postgres: durable, queryable, stores complete job history and results.
    - Pattern: Write to Postgres first (durable), then enqueue in Redis.
      Workers read from Redis but update Postgres.
    - If Redis goes down: jobs are safe in Postgres; a recovery job can
      re-enqueue pending jobs from Postgres → Redis. This is called the
      "outbox pattern" variant.

  INTERVIEW: What if Redis enqueue fails after Postgres insert?
    - The job exists in Postgres with status "pending" but isn't in Redis.
    - A background "reconciliation" task (e.g., runs every 60s) queries
      Postgres for jobs that are pending > 30s without being picked up,
      and re-enqueues them. This makes the system self-healing.
"""
import json
import uuid
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ..auth import TokenData, verify_token
from ..database import get_db, get_redis, redis_client
from ..config import settings
from ..models import Job

router = APIRouter(prefix="/jobs", tags=["jobs"])


# ─── Schemas ─────────────────────────────────────────────────────────────────
class JobSubmitRequest(BaseModel):
    job_type: str = Field(..., example="cpp_analysis")
    payload: dict = Field(..., example={"file_path": "/src/main.cpp", "query": "explain main"})
    priority: int = Field(default=0, ge=0, le=10)
    max_retries: int = Field(default=3, ge=0, le=10)

class JobResponse(BaseModel):
    id: str
    job_type: str
    status: str
    priority: int
    retry_count: int
    result: Optional[dict]
    error_message: Optional[str]
    created_at: str
    updated_at: str


# ─── Endpoints ───────────────────────────────────────────────────────────────
@router.post("/", response_model=JobResponse, status_code=201)
async def submit_job(
    body: JobSubmitRequest,
    db: AsyncSession = Depends(get_db),
    redis=Depends(get_redis),
    user: TokenData = Depends(verify_token),
):
    """
    Submit a new job.
    1. Persist to Postgres (durable)
    2. Push job ID to Redis queue (fast, workers listen here)
    """
    job = Job(
        id=uuid.uuid4(),
        job_type=body.job_type,
        payload=body.payload,
        status="pending",
        priority=body.priority,
        max_retries=body.max_retries,
        created_at=datetime.utcnow(),
        updated_at=datetime.utcnow(),
    )
    db.add(job)
    await db.flush()  # Get the ID without committing

    # Push to Redis sorted set (score = priority, so higher priority dequeued first)
    # INTERVIEW: Using ZADD with score=-priority means workers can use ZPOPMIN
    # to always get the highest-priority job efficiently. O(log N).
    queue_payload = json.dumps({"job_id": str(job.id), "job_type": job.job_type})
    await redis.zadd(settings.job_queue_key, {queue_payload: -body.priority})

    await db.commit()
    return JobResponse(**job.to_dict())


@router.get("/{job_id}", response_model=JobResponse)
async def get_job(
    job_id: str,
    db: AsyncSession = Depends(get_db),
    user: TokenData = Depends(verify_token),
):
    """Get job status and result by ID. Clients poll this for completion."""
    result = await db.execute(select(Job).where(Job.id == uuid.UUID(job_id)))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return JobResponse(**job.to_dict())


@router.get("/", response_model=list[JobResponse])
async def list_jobs(
    status: Optional[str] = Query(None, enum=["pending", "running", "completed", "failed", "cancelled"]),
    job_type: Optional[str] = Query(None),
    limit: int = Query(default=20, le=100),
    db: AsyncSession = Depends(get_db),
    user: TokenData = Depends(verify_token),
):
    """List jobs with optional filtering."""
    query = select(Job).order_by(Job.created_at.desc()).limit(limit)
    if status:
        query = query.where(Job.status == status)
    if job_type:
        query = query.where(Job.job_type == job_type)

    result = await db.execute(query)
    jobs = result.scalars().all()
    return [JobResponse(**j.to_dict()) for j in jobs]


@router.delete("/{job_id}", status_code=204)
async def cancel_job(
    job_id: str,
    db: AsyncSession = Depends(get_db),
    redis=Depends(get_redis),
    user: TokenData = Depends(verify_token),
):
    """
    Cancel a pending job.
    Removes from Redis queue and marks as cancelled in Postgres.
    """
    result = await db.execute(select(Job).where(Job.id == uuid.UUID(job_id)))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job.status not in ("pending",):
        raise HTTPException(status_code=409, detail=f"Cannot cancel job with status '{job.status}'")

    # Remove from Redis (scan for the payload containing this job_id)
    # In production: store Redis key per job for O(1) removal
    all_pending = await redis.zrange(settings.job_queue_key, 0, -1, withscores=True)
    for payload, score in all_pending:
        if job_id in payload:
            await redis.zrem(settings.job_queue_key, payload)
            break

    await db.execute(
        update(Job).where(Job.id == uuid.UUID(job_id)).values(
            status="cancelled", updated_at=datetime.utcnow()
        )
    )
    await db.commit()

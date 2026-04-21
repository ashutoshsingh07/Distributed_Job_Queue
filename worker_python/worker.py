"""
Python Worker — handles AI-related and scripted job types.

INTERVIEW NOTES:

  Why two worker types (C++ and Python)?
    - C++ worker: high-performance, compute-heavy tasks (data processing,
      number crunching, low-latency jobs). Native threading, zero GIL.
    - Python worker: AI/ML tasks (LangChain, HuggingFace), jobs that need
      rich Python ecosystem libraries. Simpler to extend.
    - The queue is language-agnostic: any process that speaks Redis can be
      a worker. This is the key architectural benefit.

  Idempotency:
    INTERVIEW: What if the same job is processed twice?
    - Network partition: worker processes job, crashes before ACKing Redis.
      Redis re-delivers to another worker → duplicate processing.
    - Solution: workers check Postgres status before processing.
      If status == "completed", skip and acknowledge. This is idempotency.
    - Better solution: use Redis Streams (XREAD + XACK) instead of sorted sets.
      XACK gives at-least-once delivery with explicit acknowledgement.
      We use sorted sets here for simplicity/interview clarity.
"""
import asyncio
import json
import logging
import math
import os
import random
import time
import uuid
from dataclasses import dataclass
from typing import Any

import redis.asyncio as aioredis
import asyncpg

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("python-worker")


@dataclass
class WorkerConfig:
    redis_url: str          = os.getenv("REDIS_URL", "redis://redis:6379/0")
    database_url: str       = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@db:5432/jobqueue")
    queue_key: str          = os.getenv("QUEUE_KEY", "jobs:pending")
    dlq_key: str            = os.getenv("DLQ_KEY", "jobs:dead_letter")
    worker_id: str          = os.getenv("WORKER_ID", f"py-worker-{uuid.uuid4().hex[:6]}")
    poll_timeout: int       = int(os.getenv("POLL_TIMEOUT", "5"))
    base_retry_delay: float = float(os.getenv("BASE_RETRY_DELAY", "1.0"))
    retry_multiplier: float = float(os.getenv("RETRY_MULTIPLIER", "2.0"))
    max_retries: int        = int(os.getenv("MAX_RETRIES", "3"))


# ─── Job handlers ─────────────────────────────────────────────────────────────
async def handle_rag_query(payload: dict) -> dict:
    """
    AI job: run a RAG query against indexed C++ codebase.
    In production: calls the RAG assistant service.
    """
    query = payload.get("query", "")
    logger.info(f"RAG query: {query[:60]}...")
    await asyncio.sleep(0.5)  # Simulate LLM call
    return {
        "answer": f"[Mock answer for: {query}]",
        "sources": ["ConfigLoader.hpp", "main.cpp"],
        "latency_ms": 487,
    }


async def handle_static_analysis(payload: dict) -> dict:
    """AI job: run static analysis on a file using Python tooling."""
    file_path = payload.get("file_path", "unknown")
    logger.info(f"Static analysis: {file_path}")
    await asyncio.sleep(0.3)
    return {"file": file_path, "issues": [], "score": 100}


async def handle_report_generation(payload: dict) -> dict:
    """Generate a summary report — uses Python's data science stack."""
    logger.info("Generating report...")
    await asyncio.sleep(1.0)
    return {"report_url": "/reports/latest.pdf", "pages": 12}


# Registry pattern: maps job_type → handler function
# INTERVIEW: Adding a new job type only requires adding an entry here.
# The worker loop doesn't change. Open/Closed Principle.
JOB_HANDLERS = {
    "rag_query":         handle_rag_query,
    "static_analysis":   handle_static_analysis,
    "report_generation": handle_report_generation,
}


# ─── DB helpers ───────────────────────────────────────────────────────────────
async def update_job_in_db(
    pool: asyncpg.Pool,
    job_id: str,
    status: str,
    result: dict | None = None,
    error: str | None = None,
    worker_id: str = "",
):
    """Update job status and result in PostgreSQL."""
    await pool.execute(
        """
        UPDATE jobs
        SET status=$1, result=$2, error_message=$3,
            worker_id=$4, updated_at=NOW(), retry_count=retry_count+1
        WHERE id=$5
        """,
        status,
        json.dumps(result) if result else None,
        error,
        worker_id,
        uuid.UUID(job_id),
    )


async def is_job_already_done(pool: asyncpg.Pool, job_id: str) -> bool:
    """
    Idempotency check: skip if already completed.
    INTERVIEW: Critical for exactly-once semantics.
    """
    row = await pool.fetchrow(
        "SELECT status FROM jobs WHERE id=$1", uuid.UUID(job_id)
    )
    return row is not None and row["status"] in ("completed", "cancelled")


# ─── Retry / backoff ──────────────────────────────────────────────────────────
def backoff_delay(retry_count: int, base: float, multiplier: float) -> float:
    """Exponential backoff with jitter."""
    delay = base * math.pow(multiplier, retry_count)
    jitter = random.uniform(0, 1)
    return delay + jitter


# ─── Main worker loop ─────────────────────────────────────────────────────────
class PythonWorker:
    def __init__(self, config: WorkerConfig):
        self.cfg = config
        self.redis: aioredis.Redis | None = None
        self.db_pool: asyncpg.Pool | None = None

    async def start(self):
        logger.info(f"╔══════════════════════════════════════╗")
        logger.info(f"║  Python Job Queue Worker             ║")
        logger.info(f"║  ID: {self.cfg.worker_id:<30}║")
        logger.info(f"╚══════════════════════════════════════╝")

        self.redis = aioredis.from_url(self.cfg.redis_url, decode_responses=True)
        self.db_pool = await asyncpg.create_pool(self.cfg.database_url, min_size=2, max_size=10)

        logger.info("Connected to Redis and PostgreSQL")
        await self._run_loop()

    async def _run_loop(self):
        """Main event loop: block on Redis queue, process jobs."""
        while True:
            try:
                # BZPOPMIN: block for poll_timeout seconds
                result = await self.redis.bzpopmin(
                    self.cfg.queue_key, timeout=self.cfg.poll_timeout
                )

                if not result:
                    continue  # Timeout, no jobs — loop back

                _, payload_str, score = result
                await self._handle_raw(payload_str, score)

            except asyncio.CancelledError:
                logger.info("Worker shutting down gracefully")
                break
            except Exception as e:
                logger.error(f"Unexpected error in worker loop: {e}", exc_info=True)
                await asyncio.sleep(1)  # Brief pause before retrying

    async def _handle_raw(self, payload_str: str, score: float):
        """Parse queue entry and dispatch to handler."""
        try:
            entry = json.loads(payload_str)
        except json.JSONDecodeError as e:
            logger.error(f"Invalid JSON in queue: {e}")
            return

        job_id      = entry.get("job_id", "unknown")
        job_type    = entry.get("job_type", "unknown")
        payload     = entry.get("payload", {})
        retry_count = entry.get("retry_count", 0)

        logger.info(f"Dequeued job_id={job_id} type={job_type} retry={retry_count}")

        # Idempotency check
        if await is_job_already_done(self.db_pool, job_id):
            logger.info(f"Job {job_id} already completed, skipping")
            return

        # Mark as running
        await update_job_in_db(self.db_pool, job_id, "running", worker_id=self.cfg.worker_id)
        await self.redis.publish("job_updates", json.dumps({"job_id": job_id, "status": "running"}))

        handler = JOB_HANDLERS.get(job_type)
        if not handler:
            await self._send_to_dlq(entry, score, f"Unknown job_type: {job_type}")
            await update_job_in_db(self.db_pool, job_id, "failed",
                                   error=f"Unknown job_type: {job_type}",
                                   worker_id=self.cfg.worker_id)
            return

        try:
            result = await handler(payload)
            await update_job_in_db(self.db_pool, job_id, "completed",
                                   result=result, worker_id=self.cfg.worker_id)
            await self.redis.publish("job_updates",
                                     json.dumps({"job_id": job_id, "status": "completed"}))
            logger.info(f"Completed job_id={job_id}")

        except Exception as e:
            logger.warning(f"Job {job_id} failed (retry {retry_count}): {e}")

            if retry_count < self.cfg.max_retries:
                delay = backoff_delay(retry_count, self.cfg.base_retry_delay, self.cfg.retry_multiplier)
                logger.info(f"Retrying job {job_id} in {delay:.1f}s")
                await asyncio.sleep(delay)

                entry["retry_count"] = retry_count + 1
                await self.redis.zadd(self.cfg.queue_key, {json.dumps(entry): score})
                await update_job_in_db(self.db_pool, job_id, "pending",
                                       error=str(e), worker_id=self.cfg.worker_id)
            else:
                logger.error(f"Job {job_id} exhausted retries — moving to DLQ")
                await self._send_to_dlq(entry, score, str(e))
                await update_job_in_db(self.db_pool, job_id, "failed",
                                       error=str(e), worker_id=self.cfg.worker_id)
                await self.redis.publish("job_updates",
                                         json.dumps({"job_id": job_id, "status": "failed"}))

    async def _send_to_dlq(self, entry: dict, original_score: float, error: str):
        """Move a failed job to the dead letter queue."""
        entry["final_error"] = error
        entry["failed_at"]   = time.time()
        dlq_score = time.time()
        await self.redis.zadd(self.cfg.dlq_key, {json.dumps(entry): dlq_score})
        logger.info(f"Moved job {entry.get('job_id')} to DLQ")


async def main():
    cfg = WorkerConfig()
    worker = PythonWorker(cfg)
    await worker.start()


if __name__ == "__main__":
    asyncio.run(main())

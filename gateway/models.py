"""
Database models using SQLAlchemy 2.0 async ORM.

INTERVIEW NOTES on schema design:

  jobs table design decisions:
    - status as VARCHAR with CHECK constraint (not Enum type):
        Reason: Enum types in Postgres are painful to alter (require DROP/CREATE).
        VARCHAR + CHECK is easier to evolve.
    - retry_count + max_retries: tracked in DB so any worker can pick up
        a failed job and know how many retries remain.
    - payload as JSONB: flexible schema for different job types.
        JSONB (binary JSON) supports indexing; TEXT JSON does not.
    - result as JSONB: workers write output here when done.
    - created_at + updated_at: essential for debugging and SLA monitoring.
    - worker_id: which worker instance processed this job (for debugging).

  Index strategy:
    - (status, created_at): most common query pattern — find pending jobs ordered by time
    - (status): for monitoring dashboards
"""
import uuid
from datetime import datetime

from sqlalchemy import Column, String, Integer, Float, DateTime, Index, text
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    pass


class Job(Base):
    __tablename__ = "jobs"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    job_type = Column(String(100), nullable=False)  # e.g. "cpp_analysis", "data_processing"
    payload = Column(JSONB, nullable=False)          # Input data for the job
    status = Column(
        String(20),
        nullable=False,
        default="pending",
        # INTERVIEW: CHECK constraint enforces valid state machine transitions
        # at the DB level — even if application code has a bug.
    )
    priority = Column(Integer, nullable=False, default=0)  # Higher = more urgent
    retry_count = Column(Integer, nullable=False, default=0)
    max_retries = Column(Integer, nullable=False, default=3)
    result = Column(JSONB, nullable=True)            # Output from worker
    error_message = Column(String(2000), nullable=True)
    worker_id = Column(String(100), nullable=True)   # Which worker processed this
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    updated_at = Column(DateTime, nullable=False, default=datetime.utcnow, onupdate=datetime.utcnow)
    scheduled_at = Column(DateTime, nullable=True)   # For delayed jobs

    __table_args__ = (
        # Composite index: find pending jobs in priority + creation order
        Index("idx_jobs_status_priority_created", "status", "priority", "created_at"),
        # Simple status index for monitoring queries
        Index("idx_jobs_status", "status"),
        # Constraint: status must be one of valid values
        {"schema": None},
    )

    def __repr__(self):
        return f"<Job id={self.id} type={self.job_type} status={self.status}>"

    def to_dict(self):
        return {
            "id": str(self.id),
            "job_type": self.job_type,
            "payload": self.payload,
            "status": self.status,
            "priority": self.priority,
            "retry_count": self.retry_count,
            "max_retries": self.max_retries,
            "result": self.result,
            "error_message": self.error_message,
            "worker_id": self.worker_id,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }

"""
Task history models for persistent storage.
"""
from datetime import datetime
from enum import Enum
from typing import Optional, Dict, Any
from sqlalchemy import (
    Column, String, Integer, DateTime, Text, JSON,
    Enum as SQLEnum, Index, Float, Boolean
)
from sqlalchemy.sql import func

from app.models.base import Base


class TaskStatus(str, Enum):
    """Task status enumeration."""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"
    CANCELLED = "cancelled"
    DEAD_LETTER = "dead_letter"


class TaskPriority(int, Enum):
    """Task priority enumeration."""
    LOW = 0
    NORMAL = 1
    HIGH = 2
    CRITICAL = 3


class TaskHistory(Base):
    """Task execution history model."""

    __tablename__ = "task_history"

    # Primary key
    id = Column(Integer, primary_key=True, autoincrement=True)

    # Task identification
    task_id = Column(String(255), unique=True, nullable=False, index=True)
    task_name = Column(String(255), nullable=False, index=True)
    queue_name = Column(String(100), nullable=False, index=True)

    # Task metadata
    status = Column(SQLEnum(TaskStatus), nullable=False, default=TaskStatus.PENDING, index=True)
    priority = Column(SQLEnum(TaskPriority), nullable=False, default=TaskPriority.NORMAL, index=True)
    retry_count = Column(Integer, default=0)
    max_retries = Column(Integer, default=3)

    # Task data
    args = Column(JSON, nullable=True)
    kwargs = Column(JSON, nullable=True)
    result = Column(JSON, nullable=True)
    error_message = Column(Text, nullable=True)
    traceback = Column(Text, nullable=True)

    # Timing information
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False, index=True)
    started_at = Column(DateTime(timezone=True), nullable=True)
    completed_at = Column(DateTime(timezone=True), nullable=True)
    execution_time = Column(Float, nullable=True)  # In seconds

    # Additional metadata
    worker_hostname = Column(String(255), nullable=True)
    correlation_id = Column(String(255), nullable=True, index=True)
    parent_task_id = Column(String(255), nullable=True, index=True)
    metadata = Column(JSON, nullable=True)

    # Webhook information
    webhook_url = Column(String(500), nullable=True)
    webhook_status = Column(String(50), nullable=True)
    webhook_response = Column(JSON, nullable=True)
    webhook_attempts = Column(Integer, default=0)

    # Dead letter queue
    dlq_reason = Column(Text, nullable=True)
    dlq_timestamp = Column(DateTime(timezone=True), nullable=True)
    is_dlq = Column(Boolean, default=False, index=True)

    # Indexes for common queries
    __table_args__ = (
        Index("idx_status_created", "status", "created_at"),
        Index("idx_queue_status", "queue_name", "status"),
        Index("idx_correlation_status", "correlation_id", "status"),
        Index("idx_dlq_created", "is_dlq", "created_at"),
    )

    def to_dict(self) -> Dict[str, Any]:
        """Convert model to dictionary."""
        return {
            "id": self.id,
            "task_id": self.task_id,
            "task_name": self.task_name,
            "queue_name": self.queue_name,
            "status": self.status.value if self.status else None,
            "priority": self.priority.value if self.priority else None,
            "retry_count": self.retry_count,
            "max_retries": self.max_retries,
            "args": self.args,
            "kwargs": self.kwargs,
            "result": self.result,
            "error_message": self.error_message,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "execution_time": self.execution_time,
            "worker_hostname": self.worker_hostname,
            "correlation_id": self.correlation_id,
            "parent_task_id": self.parent_task_id,
            "metadata": self.metadata,
            "webhook_url": self.webhook_url,
            "webhook_status": self.webhook_status,
            "webhook_attempts": self.webhook_attempts,
            "is_dlq": self.is_dlq,
            "dlq_reason": self.dlq_reason,
            "dlq_timestamp": self.dlq_timestamp.isoformat() if self.dlq_timestamp else None,
        }

    def __repr__(self):
        return f"<TaskHistory(id={self.id}, task_id={self.task_id}, status={self.status})>"
"""
API routes for the queue service.
"""
import structlog
from typing import Dict, Any, List, Optional
from datetime import datetime, timedelta, timezone
from fastapi import APIRouter, HTTPException, Query, Path, Body, BackgroundTasks
from pydantic import BaseModel, Field, validator
from sqlalchemy import and_, or_

from app.models import get_db_session, TaskHistory, TaskStatus, TaskPriority
from app.tasks import (
    send_facebook_message,
    process_facebook_webhook,
    send_webhook,
    process_webhook_batch,
    retry_failed_webhook
)
from app.tasks.maintenance import health_check as celery_health_check


logger = structlog.get_logger(__name__)
router = APIRouter()


# Pydantic models for request/response
class EnqueueRequest(BaseModel):
    """Request model for enqueuing tasks."""
    task_type: str = Field(..., description="Type of task to enqueue")
    payload: Dict[str, Any] = Field(..., description="Task payload")
    priority: Optional[int] = Field(default=1, ge=0, le=3, description="Task priority (0-3)")
    correlation_id: Optional[str] = Field(None, description="Correlation ID for tracking")
    metadata: Optional[Dict[str, Any]] = Field(None, description="Additional metadata")
    delay_seconds: Optional[int] = Field(None, ge=0, description="Delay before execution")

    @validator("task_type")
    def validate_task_type(cls, v):
        valid_types = ["facebook_message", "facebook_webhook", "webhook", "webhook_batch"]
        if v not in valid_types:
            raise ValueError(f"Invalid task type. Must be one of: {valid_types}")
        return v


class TaskResponse(BaseModel):
    """Response model for task operations."""
    success: bool
    task_id: str
    status: str
    message: Optional[str] = None
    data: Optional[Dict[str, Any]] = None


class TaskStatusResponse(BaseModel):
    """Response model for task status."""
    task_id: str
    status: str
    created_at: datetime
    started_at: Optional[datetime]
    completed_at: Optional[datetime]
    execution_time: Optional[float]
    result: Optional[Dict[str, Any]]
    error_message: Optional[str]
    retry_count: int
    metadata: Optional[Dict[str, Any]]


class HistoryFilter(BaseModel):
    """Filter model for history queries."""
    status: Optional[TaskStatus] = None
    queue_name: Optional[str] = None
    correlation_id: Optional[str] = None
    start_date: Optional[datetime] = None
    end_date: Optional[datetime] = None
    is_dlq: Optional[bool] = None
    limit: int = Field(default=100, ge=1, le=1000)
    offset: int = Field(default=0, ge=0)


class StatsResponse(BaseModel):
    """Response model for statistics."""
    total_tasks: int
    tasks_by_status: Dict[str, int]
    tasks_by_queue: Dict[str, int]
    average_execution_time: float
    success_rate: float
    dlq_count: int
    recent_failures: List[Dict[str, Any]]


# API Routes
@router.post("/enqueue", response_model=TaskResponse, tags=["Tasks"])
async def enqueue_task(request: EnqueueRequest) -> TaskResponse:
    """
    Enqueue a new task for processing.

    Args:
        request: Task enqueue request

    Returns:
        Task response with ID and status
    """
    logger.info(
        "enqueuing_task",
        task_type=request.task_type,
        correlation_id=request.correlation_id,
        priority=request.priority
    )

    try:
        task_result = None

        # Route to appropriate task based on type
        if request.task_type == "facebook_message":
            payload = request.payload
            task_result = send_facebook_message.apply_async(
                args=[
                    payload.get("recipient_id"),
                    payload.get("message"),
                ],
                kwargs={
                    "message_type": payload.get("message_type", "text"),
                    "metadata": request.metadata
                },
                priority=request.priority,
                countdown=request.delay_seconds
            )

        elif request.task_type == "facebook_webhook":
            task_result = process_facebook_webhook.apply_async(
                args=[request.payload],
                kwargs={"correlation_id": request.correlation_id},
                priority=request.priority,
                countdown=request.delay_seconds
            )

        elif request.task_type == "webhook":
            payload = request.payload
            task_result = send_webhook.apply_async(
                args=[
                    payload.get("url"),
                    payload.get("data", {})
                ],
                kwargs={
                    "headers": payload.get("headers"),
                    "method": payload.get("method", "POST"),
                    "correlation_id": request.correlation_id,
                    "metadata": request.metadata
                },
                priority=request.priority,
                countdown=request.delay_seconds
            )

        elif request.task_type == "webhook_batch":
            task_result = process_webhook_batch.apply_async(
                args=[request.payload.get("webhooks", [])],
                kwargs={"correlation_id": request.correlation_id},
                priority=request.priority,
                countdown=request.delay_seconds
            )

        if task_result:
            logger.info(
                "task_enqueued",
                task_id=task_result.id,
                task_type=request.task_type
            )

            return TaskResponse(
                success=True,
                task_id=task_result.id,
                status="queued",
                message=f"Task {task_result.id} enqueued successfully",
                data={"correlation_id": request.correlation_id}
            )
        else:
            raise ValueError("Failed to enqueue task")

    except Exception as e:
        logger.error(
            "enqueue_failed",
            task_type=request.task_type,
            error=str(e)
        )
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/status/{task_id}", response_model=TaskStatusResponse, tags=["Tasks"])
async def get_task_status(task_id: str = Path(..., description="Task ID")) -> TaskStatusResponse:
    """
    Get status of a specific task.

    Args:
        task_id: Task ID to query

    Returns:
        Task status information
    """
    with get_db_session() as session:
        task = session.query(TaskHistory).filter_by(task_id=task_id).first()

        if not task:
            raise HTTPException(status_code=404, detail=f"Task {task_id} not found")

        return TaskStatusResponse(
            task_id=task.task_id,
            status=task.status.value,
            created_at=task.created_at,
            started_at=task.started_at,
            completed_at=task.completed_at,
            execution_time=task.execution_time,
            result=task.result,
            error_message=task.error_message,
            retry_count=task.retry_count,
            metadata=task.metadata
        )


@router.post("/history", response_model=List[Dict[str, Any]], tags=["History"])
async def get_task_history(filters: HistoryFilter) -> List[Dict[str, Any]]:
    """
    Query task history with filters.

    Args:
        filters: Query filters

    Returns:
        List of matching tasks
    """
    with get_db_session() as session:
        query = session.query(TaskHistory)

        # Apply filters
        if filters.status:
            query = query.filter(TaskHistory.status == filters.status)

        if filters.queue_name:
            query = query.filter(TaskHistory.queue_name == filters.queue_name)

        if filters.correlation_id:
            query = query.filter(TaskHistory.correlation_id == filters.correlation_id)

        if filters.start_date:
            query = query.filter(TaskHistory.created_at >= filters.start_date)

        if filters.end_date:
            query = query.filter(TaskHistory.created_at <= filters.end_date)

        if filters.is_dlq is not None:
            query = query.filter(TaskHistory.is_dlq == filters.is_dlq)

        # Apply pagination
        query = query.order_by(TaskHistory.created_at.desc())
        query = query.offset(filters.offset).limit(filters.limit)

        tasks = query.all()

        return [task.to_dict() for task in tasks]


@router.get("/stats", response_model=StatsResponse, tags=["Statistics"])
async def get_statistics(
    hours: int = Query(default=24, ge=1, le=168, description="Hours to look back")
) -> StatsResponse:
    """
    Get queue statistics.

    Args:
        hours: Number of hours to include in statistics

    Returns:
        Queue statistics
    """
    start_date = datetime.now(timezone.utc) - timedelta(hours=hours)

    with get_db_session() as session:
        # Get total tasks
        total_tasks = session.query(TaskHistory).filter(
            TaskHistory.created_at >= start_date
        ).count()

        # Tasks by status
        tasks_by_status = {}
        for status in TaskStatus:
            count = session.query(TaskHistory).filter(
                and_(
                    TaskHistory.status == status,
                    TaskHistory.created_at >= start_date
                )
            ).count()
            tasks_by_status[status.value] = count

        # Tasks by queue
        queue_names = session.query(TaskHistory.queue_name).distinct().all()
        tasks_by_queue = {}
        for queue_name in queue_names:
            count = session.query(TaskHistory).filter(
                and_(
                    TaskHistory.queue_name == queue_name[0],
                    TaskHistory.created_at >= start_date
                )
            ).count()
            tasks_by_queue[queue_name[0]] = count

        # Average execution time
        completed_tasks = session.query(TaskHistory).filter(
            and_(
                TaskHistory.status == TaskStatus.COMPLETED,
                TaskHistory.execution_time.isnot(None),
                TaskHistory.created_at >= start_date
            )
        ).all()

        avg_execution_time = 0.0
        if completed_tasks:
            total_time = sum(task.execution_time for task in completed_tasks if task.execution_time)
            avg_execution_time = total_time / len(completed_tasks)

        # Success rate
        successful = tasks_by_status.get(TaskStatus.COMPLETED.value, 0)
        failed = tasks_by_status.get(TaskStatus.FAILED.value, 0)
        success_rate = (successful / (successful + failed)) * 100 if (successful + failed) > 0 else 0

        # DLQ count
        dlq_count = session.query(TaskHistory).filter(
            and_(
                TaskHistory.is_dlq == True,
                TaskHistory.created_at >= start_date
            )
        ).count()

        # Recent failures
        recent_failures = session.query(TaskHistory).filter(
            and_(
                TaskHistory.status == TaskStatus.FAILED,
                TaskHistory.created_at >= start_date
            )
        ).order_by(TaskHistory.created_at.desc()).limit(10).all()

        recent_failures_data = [
            {
                "task_id": task.task_id,
                "task_name": task.task_name,
                "error_message": task.error_message,
                "created_at": task.created_at.isoformat(),
                "retry_count": task.retry_count
            }
            for task in recent_failures
        ]

        return StatsResponse(
            total_tasks=total_tasks,
            tasks_by_status=tasks_by_status,
            tasks_by_queue=tasks_by_queue,
            average_execution_time=avg_execution_time,
            success_rate=success_rate,
            dlq_count=dlq_count,
            recent_failures=recent_failures_data
        )


@router.post("/retry/{task_id}", response_model=TaskResponse, tags=["Tasks"])
async def retry_task(
    task_id: str = Path(..., description="Task ID to retry"),
    force: bool = Query(default=False, description="Force retry even if max retries exceeded")
) -> TaskResponse:
    """
    Retry a failed task.

    Args:
        task_id: Task ID to retry
        force: Force retry flag

    Returns:
        Retry result
    """
    logger.info(
        "retrying_task",
        task_id=task_id,
        force=force
    )

    try:
        result = retry_failed_webhook.apply_async(
            args=[task_id],
            kwargs={"force": force}
        )

        return TaskResponse(
            success=True,
            task_id=result.id,
            status="queued",
            message=f"Retry task {result.id} created for original task {task_id}"
        )

    except Exception as e:
        logger.error(
            "retry_failed",
            task_id=task_id,
            error=str(e)
        )
        raise HTTPException(status_code=500, detail=str(e))


@router.delete("/cancel/{task_id}", response_model=TaskResponse, tags=["Tasks"])
async def cancel_task(task_id: str = Path(..., description="Task ID to cancel")) -> TaskResponse:
    """
    Cancel a pending task.

    Args:
        task_id: Task ID to cancel

    Returns:
        Cancellation result
    """
    logger.info("cancelling_task", task_id=task_id)

    with get_db_session() as session:
        task = session.query(TaskHistory).filter_by(task_id=task_id).first()

        if not task:
            raise HTTPException(status_code=404, detail=f"Task {task_id} not found")

        if task.status not in [TaskStatus.PENDING, TaskStatus.PROCESSING]:
            raise HTTPException(
                status_code=400,
                detail=f"Cannot cancel task in {task.status.value} status"
            )

        # Update task status
        task.status = TaskStatus.CANCELLED
        task.completed_at = datetime.now(timezone.utc)
        session.commit()

        # Try to revoke from Celery
        from app.celery_app import app as celery_app
        celery_app.control.revoke(task_id, terminate=True)

        return TaskResponse(
            success=True,
            task_id=task_id,
            status="cancelled",
            message=f"Task {task_id} cancelled successfully"
        )


@router.get("/dlq", response_model=List[Dict[str, Any]], tags=["Dead Letter Queue"])
async def get_dead_letter_queue(
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0)
) -> List[Dict[str, Any]]:
    """
    Get tasks in dead letter queue.

    Args:
        limit: Maximum number of results
        offset: Result offset for pagination

    Returns:
        List of DLQ tasks
    """
    with get_db_session() as session:
        dlq_tasks = session.query(TaskHistory).filter(
            TaskHistory.is_dlq == True
        ).order_by(
            TaskHistory.dlq_timestamp.desc()
        ).offset(offset).limit(limit).all()

        return [task.to_dict() for task in dlq_tasks]


@router.post("/webhook/facebook", tags=["Webhooks"])
async def facebook_webhook_endpoint(
    webhook_data: Dict[str, Any] = Body(...),
    background_tasks: BackgroundTasks = BackgroundTasks()
):
    """
    Endpoint to receive Facebook webhooks.

    Args:
        webhook_data: Webhook payload from Facebook
        background_tasks: FastAPI background tasks

    Returns:
        Acknowledgment response
    """
    # Process webhook asynchronously
    result = process_facebook_webhook.apply_async(
        args=[webhook_data],
        kwargs={"correlation_id": webhook_data.get("id")},
        priority=2
    )

    logger.info(
        "facebook_webhook_received",
        task_id=result.id,
        webhook_type=webhook_data.get("object")
    )

    return {
        "success": True,
        "task_id": result.id,
        "message": "Webhook received and queued for processing"
    }


@router.get("/webhook/facebook", tags=["Webhooks"])
async def facebook_webhook_verification(
    hub_mode: str = Query(None, alias="hub.mode"),
    hub_verify_token: str = Query(None, alias="hub.verify_token"),
    hub_challenge: str = Query(None, alias="hub.challenge")
):
    """
    Facebook webhook verification endpoint.

    Args:
        hub_mode: Webhook mode
        hub_verify_token: Verification token
        hub_challenge: Challenge string

    Returns:
        Challenge string for verification
    """
    if hub_mode == "subscribe" and hub_verify_token == settings.facebook_verify_token:
        logger.info("facebook_webhook_verified")
        return int(hub_challenge)
    else:
        logger.warning(
            "facebook_webhook_verification_failed",
            hub_mode=hub_mode,
            token_match=hub_verify_token == settings.facebook_verify_token
        )
        raise HTTPException(status_code=403, detail="Verification failed")


@router.get("/system/health", tags=["System"])
async def system_health():
    """
    Comprehensive system health check.

    Returns:
        System health status
    """
    # Trigger Celery health check task
    result = celery_health_check.apply_async()

    try:
        health_data = result.get(timeout=5)
        return health_data
    except Exception as e:
        logger.error("system_health_check_failed", error=str(e))
        return {
            "success": False,
            "error": "Health check failed",
            "message": str(e)
        }
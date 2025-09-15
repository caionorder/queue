"""
Maintenance and housekeeping tasks.
"""
import os
import json
import structlog
from datetime import datetime, timedelta, timezone
from typing import Dict, Any, Optional
from celery import current_task
from sqlalchemy import and_

from app.celery_app import app
from app.config import settings
from app.models import get_db_session, TaskHistory, TaskStatus
from app.tasks.webhooks import retry_failed_webhook


logger = structlog.get_logger(__name__)


@app.task(
    name="app.tasks.maintenance.cleanup_old_history",
    bind=True,
    queue="default"
)
def cleanup_old_history(
    self,
    retention_days: Optional[int] = None,
    batch_size: int = 1000
) -> Dict[str, Any]:
    """
    Clean up old task history records.

    Args:
        retention_days: Days to retain history (uses config if not specified)
        batch_size: Number of records to delete per batch

    Returns:
        Cleanup results
    """
    retention_days = retention_days or settings.dlq_retention_days
    cutoff_date = datetime.now(timezone.utc) - timedelta(days=retention_days)

    logger.info(
        "starting_history_cleanup",
        retention_days=retention_days,
        cutoff_date=cutoff_date.isoformat()
    )

    total_deleted = 0
    batches_processed = 0

    with get_db_session() as session:
        while True:
            # Find old records
            old_records = session.query(TaskHistory).filter(
                and_(
                    TaskHistory.created_at < cutoff_date,
                    TaskHistory.status.in_([
                        TaskStatus.COMPLETED,
                        TaskStatus.FAILED,
                        TaskStatus.CANCELLED
                    ])
                )
            ).limit(batch_size).all()

            if not old_records:
                break

            # Delete batch
            for record in old_records:
                session.delete(record)

            session.commit()
            batch_count = len(old_records)
            total_deleted += batch_count
            batches_processed += 1

            logger.info(
                "cleanup_batch_processed",
                batch_size=batch_count,
                total_deleted=total_deleted,
                batches_processed=batches_processed
            )

    logger.info(
        "history_cleanup_completed",
        total_deleted=total_deleted,
        batches_processed=batches_processed
    )

    return {
        "success": True,
        "total_deleted": total_deleted,
        "batches_processed": batches_processed,
        "retention_days": retention_days
    }


@app.task(
    name="app.tasks.maintenance.process_dead_letter_queue",
    bind=True,
    queue="dead_letter"
)
def process_dead_letter_queue(
    self,
    max_tasks: int = 100,
    retry_delay_hours: int = 24
) -> Dict[str, Any]:
    """
    Process tasks in dead letter queue for potential retry.

    Args:
        max_tasks: Maximum tasks to process
        retry_delay_hours: Minimum hours before retry attempt

    Returns:
        Processing results
    """
    retry_cutoff = datetime.now(timezone.utc) - timedelta(hours=retry_delay_hours)

    logger.info(
        "processing_dead_letter_queue",
        max_tasks=max_tasks,
        retry_cutoff=retry_cutoff.isoformat()
    )

    tasks_processed = 0
    tasks_retried = 0
    tasks_skipped = 0

    with get_db_session() as session:
        # Find DLQ tasks eligible for retry
        dlq_tasks = session.query(TaskHistory).filter(
            and_(
                TaskHistory.is_dlq == True,
                TaskHistory.status == TaskStatus.DEAD_LETTER,
                TaskHistory.dlq_timestamp < retry_cutoff
            )
        ).limit(max_tasks).all()

        for task in dlq_tasks:
            tasks_processed += 1

            # Check if task should be retried
            if _should_retry_dlq_task(task):
                try:
                    # Attempt retry based on task type
                    if task.task_name == "send_webhook":
                        result = retry_failed_webhook.apply_async(
                            args=[task.task_id],
                            kwargs={"force": True}
                        )
                        tasks_retried += 1
                        logger.info(
                            "dlq_task_retried",
                            original_task_id=task.task_id,
                            new_task_id=result.id
                        )
                    else:
                        # For other task types, you would implement specific retry logic
                        tasks_skipped += 1
                        logger.warning(
                            "dlq_task_retry_not_implemented",
                            task_id=task.task_id,
                            task_name=task.task_name
                        )
                except Exception as e:
                    logger.error(
                        "dlq_retry_failed",
                        task_id=task.task_id,
                        error=str(e)
                    )
                    tasks_skipped += 1
            else:
                tasks_skipped += 1
                logger.info(
                    "dlq_task_skipped",
                    task_id=task.task_id,
                    reason="Not eligible for retry"
                )

            # Update DLQ metadata
            task.metadata = task.metadata or {}
            task.metadata["last_dlq_check"] = datetime.now(timezone.utc).isoformat()
            session.commit()

    logger.info(
        "dead_letter_queue_processed",
        tasks_processed=tasks_processed,
        tasks_retried=tasks_retried,
        tasks_skipped=tasks_skipped
    )

    return {
        "success": True,
        "tasks_processed": tasks_processed,
        "tasks_retried": tasks_retried,
        "tasks_skipped": tasks_skipped
    }


def _should_retry_dlq_task(task: TaskHistory) -> bool:
    """
    Determine if a DLQ task should be retried.

    Args:
        task: Task history record

    Returns:
        True if task should be retried
    """
    # Don't retry if already retried recently
    metadata = task.metadata or {}
    last_check = metadata.get("last_dlq_check")
    if last_check:
        last_check_time = datetime.fromisoformat(last_check)
        if datetime.now(timezone.utc) - last_check_time < timedelta(hours=6):
            return False

    # Don't retry if exceeded absolute max retries
    if task.retry_count >= settings.dlq_max_retries * 2:
        return False

    # Check for specific error patterns that shouldn't be retried
    error_message = (task.error_message or "").lower()
    non_retriable_errors = [
        "invalid url",
        "authentication failed",
        "forbidden",
        "not found",
        "bad request"
    ]

    for error in non_retriable_errors:
        if error in error_message:
            return False

    return True


@app.task(
    name="app.tasks.maintenance.backup_history",
    bind=True,
    queue="default"
)
def backup_history(
    self,
    output_dir: str = "/tmp/queue_backups",
    days_to_backup: int = 7
) -> Dict[str, Any]:
    """
    Backup task history to JSON files.

    Args:
        output_dir: Directory for backup files
        days_to_backup: Number of days to backup

    Returns:
        Backup results
    """
    start_date = datetime.now(timezone.utc) - timedelta(days=days_to_backup)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

    logger.info(
        "starting_history_backup",
        output_dir=output_dir,
        days_to_backup=days_to_backup,
        start_date=start_date.isoformat()
    )

    # Create output directory
    os.makedirs(output_dir, exist_ok=True)

    backup_files = []
    total_records = 0

    with get_db_session() as session:
        # Backup by status
        for status in TaskStatus:
            records = session.query(TaskHistory).filter(
                and_(
                    TaskHistory.status == status,
                    TaskHistory.created_at >= start_date
                )
            ).all()

            if records:
                filename = f"backup_{status.value}_{timestamp}.json"
                filepath = os.path.join(output_dir, filename)

                # Convert to JSON
                data = [record.to_dict() for record in records]

                # Write to file
                with open(filepath, "w") as f:
                    json.dump(data, f, indent=2, default=str)

                backup_files.append(filepath)
                total_records += len(records)

                logger.info(
                    "backup_file_created",
                    filename=filename,
                    record_count=len(records),
                    status=status.value
                )

    # Create summary file
    summary_file = os.path.join(output_dir, f"backup_summary_{timestamp}.json")
    summary = {
        "timestamp": timestamp,
        "start_date": start_date.isoformat(),
        "days_backed_up": days_to_backup,
        "total_records": total_records,
        "files": backup_files,
        "status_counts": {}
    }

    # Add status counts
    with get_db_session() as session:
        for status in TaskStatus:
            count = session.query(TaskHistory).filter(
                and_(
                    TaskHistory.status == status,
                    TaskHistory.created_at >= start_date
                )
            ).count()
            summary["status_counts"][status.value] = count

    with open(summary_file, "w") as f:
        json.dump(summary, f, indent=2)

    logger.info(
        "history_backup_completed",
        total_records=total_records,
        backup_files=len(backup_files),
        summary_file=summary_file
    )

    return {
        "success": True,
        "total_records": total_records,
        "backup_files": backup_files,
        "summary_file": summary_file
    }


@app.task(
    name="app.tasks.maintenance.health_check",
    bind=True,
    queue="default"
)
def health_check(self) -> Dict[str, Any]:
    """
    Perform health check on the queue system.

    Returns:
        Health check results
    """
    task_id = current_task.request.id
    checks = {
        "database": False,
        "redis": False,
        "task_execution": True
    }

    # Check database connection
    try:
        with get_db_session() as session:
            session.execute("SELECT 1")
            checks["database"] = True
    except Exception as e:
        logger.error("health_check_database_failed", error=str(e))

    # Check Redis connection
    try:
        import redis
        r = redis.from_url(settings.redis_url)
        r.ping()
        checks["redis"] = True
    except Exception as e:
        logger.error("health_check_redis_failed", error=str(e))

    # Get queue statistics
    stats = {}
    try:
        with get_db_session() as session:
            for status in TaskStatus:
                count = session.query(TaskHistory).filter(
                    TaskHistory.status == status
                ).count()
                stats[status.value] = count
    except Exception as e:
        logger.error("health_check_stats_failed", error=str(e))

    all_healthy = all(checks.values())

    logger.info(
        "health_check_completed",
        task_id=task_id,
        healthy=all_healthy,
        checks=checks,
        stats=stats
    )

    return {
        "success": True,
        "healthy": all_healthy,
        "checks": checks,
        "statistics": stats,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }
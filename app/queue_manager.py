"""
Queue Manager for centralized queue operations.
"""
import structlog
from typing import Dict, Any, List, Optional, Tuple
from datetime import datetime, timedelta, timezone
from celery import Celery
from celery.result import AsyncResult
from sqlalchemy import and_, func

from app.config import settings
from app.models import get_db_session, TaskHistory, TaskStatus, TaskPriority
from app.celery_app import app as celery_app


logger = structlog.get_logger(__name__)


class QueueManager:
    """Centralized manager for queue operations."""

    def __init__(self, celery_app: Optional[Celery] = None):
        """
        Initialize Queue Manager.

        Args:
            celery_app: Celery application instance
        """
        self.celery = celery_app or celery_app
        self._queue_config = {
            "default": {"priority": TaskPriority.NORMAL, "max_retries": 3},
            "facebook": {"priority": TaskPriority.HIGH, "max_retries": 5},
            "webhooks": {"priority": TaskPriority.NORMAL, "max_retries": 3},
            "dead_letter": {"priority": TaskPriority.LOW, "max_retries": 0},
        }

    def enqueue_task(
        self,
        task_name: str,
        args: Optional[List] = None,
        kwargs: Optional[Dict[str, Any]] = None,
        queue: str = "default",
        priority: Optional[TaskPriority] = None,
        delay_seconds: Optional[int] = None,
        correlation_id: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None
    ) -> Tuple[str, bool]:
        """
        Enqueue a task with comprehensive tracking.

        Args:
            task_name: Name of the task to execute
            args: Task arguments
            kwargs: Task keyword arguments
            queue: Queue name
            priority: Task priority
            delay_seconds: Delay before execution
            correlation_id: Correlation ID for tracking
            metadata: Additional metadata

        Returns:
            Tuple of (task_id, success)
        """
        try:
            # Get task
            task = self.celery.tasks.get(task_name)
            if not task:
                logger.error("task_not_found", task_name=task_name)
                return "", False

            # Set priority
            if priority is None:
                priority = self._queue_config.get(queue, {}).get(
                    "priority", TaskPriority.NORMAL
                )

            # Create history entry
            with get_db_session() as session:
                history = TaskHistory(
                    task_id="",  # Will be updated
                    task_name=task_name,
                    queue_name=queue,
                    status=TaskStatus.PENDING,
                    priority=priority,
                    args=args,
                    kwargs=kwargs,
                    correlation_id=correlation_id,
                    metadata=metadata,
                    max_retries=self._queue_config.get(queue, {}).get("max_retries", 3)
                )
                session.add(history)
                session.flush()  # Get ID without committing

                # Apply task
                result = task.apply_async(
                    args=args or [],
                    kwargs=kwargs or {},
                    queue=queue,
                    priority=priority.value,
                    countdown=delay_seconds,
                    task_id=None  # Let Celery generate ID
                )

                # Update history with task ID
                history.task_id = result.id
                session.commit()

                logger.info(
                    "task_enqueued",
                    task_id=result.id,
                    task_name=task_name,
                    queue=queue,
                    priority=priority.value,
                    correlation_id=correlation_id
                )

                return result.id, True

        except Exception as e:
            logger.error(
                "enqueue_failed",
                task_name=task_name,
                error=str(e)
            )
            return "", False

    def get_task_status(self, task_id: str) -> Optional[Dict[str, Any]]:
        """
        Get comprehensive task status.

        Args:
            task_id: Task ID

        Returns:
            Task status information
        """
        try:
            # Get from database
            with get_db_session() as session:
                history = session.query(TaskHistory).filter_by(
                    task_id=task_id
                ).first()

                if not history:
                    return None

                # Get Celery status
                result = AsyncResult(task_id, app=self.celery)
                celery_status = {
                    "state": result.state,
                    "ready": result.ready(),
                    "successful": result.successful() if result.ready() else None,
                    "failed": result.failed() if result.ready() else None,
                }

                return {
                    "task_id": task_id,
                    "task_name": history.task_name,
                    "queue_name": history.queue_name,
                    "status": history.status.value,
                    "celery_status": celery_status,
                    "priority": history.priority.value,
                    "created_at": history.created_at.isoformat(),
                    "started_at": history.started_at.isoformat() if history.started_at else None,
                    "completed_at": history.completed_at.isoformat() if history.completed_at else None,
                    "execution_time": history.execution_time,
                    "retry_count": history.retry_count,
                    "result": history.result,
                    "error_message": history.error_message,
                    "is_dlq": history.is_dlq,
                    "correlation_id": history.correlation_id,
                    "metadata": history.metadata
                }

        except Exception as e:
            logger.error(
                "get_status_failed",
                task_id=task_id,
                error=str(e)
            )
            return None

    def cancel_task(self, task_id: str, terminate: bool = False) -> bool:
        """
        Cancel a task.

        Args:
            task_id: Task ID to cancel
            terminate: Whether to terminate running task

        Returns:
            Success status
        """
        try:
            # Update database
            with get_db_session() as session:
                history = session.query(TaskHistory).filter_by(
                    task_id=task_id
                ).first()

                if not history:
                    logger.error("task_not_found", task_id=task_id)
                    return False

                if history.status not in [TaskStatus.PENDING, TaskStatus.PROCESSING]:
                    logger.warning(
                        "cannot_cancel_task",
                        task_id=task_id,
                        status=history.status.value
                    )
                    return False

                history.status = TaskStatus.CANCELLED
                history.completed_at = datetime.now(timezone.utc)
                session.commit()

            # Revoke in Celery
            self.celery.control.revoke(task_id, terminate=terminate)

            logger.info(
                "task_cancelled",
                task_id=task_id,
                terminate=terminate
            )

            return True

        except Exception as e:
            logger.error(
                "cancel_failed",
                task_id=task_id,
                error=str(e)
            )
            return False

    def get_queue_stats(self, queue_name: Optional[str] = None) -> Dict[str, Any]:
        """
        Get queue statistics.

        Args:
            queue_name: Optional queue name filter

        Returns:
            Queue statistics
        """
        try:
            with get_db_session() as session:
                base_query = session.query(TaskHistory)

                if queue_name:
                    base_query = base_query.filter(TaskHistory.queue_name == queue_name)

                # Get counts by status
                status_counts = {}
                for status in TaskStatus:
                    count = base_query.filter(TaskHistory.status == status).count()
                    status_counts[status.value] = count

                # Get average execution time
                avg_time_result = base_query.filter(
                    and_(
                        TaskHistory.status == TaskStatus.COMPLETED,
                        TaskHistory.execution_time.isnot(None)
                    )
                ).with_entities(func.avg(TaskHistory.execution_time)).scalar()

                avg_execution_time = float(avg_time_result) if avg_time_result else 0.0

                # Get tasks per hour for last 24 hours
                last_24h = datetime.now(timezone.utc) - timedelta(hours=24)
                hourly_tasks = base_query.filter(
                    TaskHistory.created_at >= last_24h
                ).count()

                # Get DLQ count
                dlq_count = base_query.filter(TaskHistory.is_dlq == True).count()

                # Get active workers from Celery
                inspect = self.celery.control.inspect()
                active_workers = len(inspect.active_queues() or {})

                return {
                    "queue_name": queue_name or "all",
                    "status_counts": status_counts,
                    "total_tasks": sum(status_counts.values()),
                    "average_execution_time": avg_execution_time,
                    "tasks_per_hour": hourly_tasks / 24 if hourly_tasks > 0 else 0,
                    "dlq_count": dlq_count,
                    "active_workers": active_workers,
                    "timestamp": datetime.now(timezone.utc).isoformat()
                }

        except Exception as e:
            logger.error(
                "get_stats_failed",
                queue_name=queue_name,
                error=str(e)
            )
            return {}

    def get_failed_tasks(
        self,
        limit: int = 100,
        include_dlq: bool = True
    ) -> List[Dict[str, Any]]:
        """
        Get failed tasks.

        Args:
            limit: Maximum number of tasks to return
            include_dlq: Whether to include DLQ tasks

        Returns:
            List of failed tasks
        """
        try:
            with get_db_session() as session:
                query = session.query(TaskHistory).filter(
                    TaskHistory.status == TaskStatus.FAILED
                )

                if include_dlq:
                    query = query.filter(
                        or_(
                            TaskHistory.status == TaskStatus.FAILED,
                            TaskHistory.is_dlq == True
                        )
                    )

                tasks = query.order_by(
                    TaskHistory.created_at.desc()
                ).limit(limit).all()

                return [task.to_dict() for task in tasks]

        except Exception as e:
            logger.error(
                "get_failed_tasks_failed",
                error=str(e)
            )
            return []

    def retry_failed_tasks(
        self,
        task_ids: Optional[List[str]] = None,
        max_tasks: int = 10
    ) -> Dict[str, Any]:
        """
        Retry failed tasks.

        Args:
            task_ids: Specific task IDs to retry
            max_tasks: Maximum tasks to retry if no IDs specified

        Returns:
            Retry results
        """
        retried = []
        failed = []

        try:
            with get_db_session() as session:
                if task_ids:
                    tasks = session.query(TaskHistory).filter(
                        TaskHistory.task_id.in_(task_ids)
                    ).all()
                else:
                    tasks = session.query(TaskHistory).filter(
                        TaskHistory.status == TaskStatus.FAILED
                    ).limit(max_tasks).all()

                for task in tasks:
                    try:
                        # Re-enqueue task
                        new_task_id, success = self.enqueue_task(
                            task_name=task.task_name,
                            args=task.args,
                            kwargs=task.kwargs,
                            queue=task.queue_name,
                            priority=TaskPriority(task.priority.value),
                            correlation_id=task.correlation_id,
                            metadata={
                                "retry_of": task.task_id,
                                "original_created": task.created_at.isoformat()
                            }
                        )

                        if success:
                            retried.append({
                                "original_id": task.task_id,
                                "new_id": new_task_id
                            })

                            # Update original task
                            task.metadata = task.metadata or {}
                            task.metadata["retried_as"] = new_task_id
                            session.commit()
                        else:
                            failed.append(task.task_id)

                    except Exception as e:
                        logger.error(
                            "retry_task_failed",
                            task_id=task.task_id,
                            error=str(e)
                        )
                        failed.append(task.task_id)

                return {
                    "success": True,
                    "retried": retried,
                    "failed": failed,
                    "total_retried": len(retried),
                    "total_failed": len(failed)
                }

        except Exception as e:
            logger.error(
                "retry_failed_tasks_error",
                error=str(e)
            )
            return {
                "success": False,
                "error": str(e),
                "retried": retried,
                "failed": failed
            }

    def purge_queue(self, queue_name: str) -> Dict[str, Any]:
        """
        Purge all pending tasks from a queue.

        Args:
            queue_name: Queue name to purge

        Returns:
            Purge results
        """
        try:
            # Purge from Celery
            purged = self.celery.control.purge()

            # Update database
            with get_db_session() as session:
                updated = session.query(TaskHistory).filter(
                    and_(
                        TaskHistory.queue_name == queue_name,
                        TaskHistory.status == TaskStatus.PENDING
                    )
                ).update({
                    "status": TaskStatus.CANCELLED,
                    "completed_at": datetime.now(timezone.utc)
                })
                session.commit()

            logger.warning(
                "queue_purged",
                queue_name=queue_name,
                celery_purged=purged,
                db_updated=updated
            )

            return {
                "success": True,
                "queue_name": queue_name,
                "celery_purged": purged,
                "database_updated": updated
            }

        except Exception as e:
            logger.error(
                "purge_failed",
                queue_name=queue_name,
                error=str(e)
            )
            return {
                "success": False,
                "error": str(e)
            }


# Create global instance
queue_manager = QueueManager()
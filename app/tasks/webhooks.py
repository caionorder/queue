"""
Webhook-related Celery tasks.
"""
import httpx
import structlog
from typing import Dict, Any, List, Optional
from datetime import datetime, timezone
from celery import current_task, group
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type
)

from app.celery_app import app
from app.config import settings
from app.models import get_db_session, TaskHistory, TaskStatus, TaskPriority


logger = structlog.get_logger(__name__)


@app.task(
    name="app.tasks.webhooks.send_webhook",
    bind=True,
    queue="webhooks",
    max_retries=settings.webhook_max_retries,
    default_retry_delay=settings.webhook_retry_delay
)
def send_webhook(
    self,
    url: str,
    payload: Dict[str, Any],
    headers: Optional[Dict[str, str]] = None,
    method: str = "POST",
    correlation_id: Optional[str] = None,
    metadata: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    """
    Send webhook to external endpoint.

    Args:
        url: Webhook endpoint URL
        payload: Webhook payload
        headers: Optional headers
        method: HTTP method (POST, PUT, etc.)
        correlation_id: Correlation ID for tracking
        metadata: Additional metadata

    Returns:
        Webhook response
    """
    task_id = current_task.request.id
    logger.info(
        "sending_webhook",
        task_id=task_id,
        url=url,
        method=method,
        correlation_id=correlation_id
    )

    # Create history entry
    with get_db_session() as session:
        history = TaskHistory(
            task_id=task_id,
            task_name="send_webhook",
            queue_name="webhooks",
            status=TaskStatus.PROCESSING,
            priority=TaskPriority.NORMAL,
            kwargs={
                "url": url,
                "payload": payload,
                "method": method
            },
            started_at=datetime.now(timezone.utc),
            worker_hostname=current_task.request.hostname,
            correlation_id=correlation_id,
            metadata=metadata,
            webhook_url=url,
            webhook_attempts=self.request.retries + 1
        )
        session.add(history)
        session.commit()
        history_id = history.id

    try:
        # Prepare headers
        request_headers = {
            "Content-Type": "application/json",
            "X-Correlation-ID": correlation_id or task_id,
            "X-Task-ID": task_id,
            "User-Agent": "QueueService/1.0"
        }
        if headers:
            request_headers.update(headers)

        # Send request
        response_data = _send_webhook_request(
            url=url,
            method=method,
            headers=request_headers,
            payload=payload,
            timeout=settings.webhook_timeout
        )

        # Update history with success
        with get_db_session() as session:
            history = session.query(TaskHistory).filter_by(id=history_id).first()
            if history:
                history.status = TaskStatus.COMPLETED
                history.completed_at = datetime.now(timezone.utc)
                history.execution_time = (
                    history.completed_at - history.started_at
                ).total_seconds()
                history.webhook_status = "success"
                history.webhook_response = response_data
                history.result = {
                    "status_code": response_data.get("status_code"),
                    "success": True
                }
                session.commit()

        logger.info(
            "webhook_sent",
            task_id=task_id,
            url=url,
            status_code=response_data.get("status_code"),
            correlation_id=correlation_id
        )

        return {
            "success": True,
            "url": url,
            "status_code": response_data.get("status_code"),
            "response": response_data,
            "correlation_id": correlation_id
        }

    except Exception as e:
        logger.error(
            "webhook_failed",
            task_id=task_id,
            url=url,
            error=str(e),
            retry_count=self.request.retries
        )

        # Update history with failure
        with get_db_session() as session:
            history = session.query(TaskHistory).filter_by(id=history_id).first()
            if history:
                history.status = TaskStatus.RETRYING if self.request.retries < self.max_retries else TaskStatus.FAILED
                history.error_message = str(e)
                history.retry_count = self.request.retries
                history.webhook_status = "failed"
                history.webhook_attempts = self.request.retries + 1
                session.commit()

        # Retry if possible
        if self.request.retries < self.max_retries:
            countdown = settings.webhook_retry_delay * (2 ** self.request.retries)
            raise self.retry(exc=e, countdown=countdown)
        else:
            # Move to dead letter queue
            _move_to_dlq(task_id, f"Webhook failed after {self.max_retries} retries: {str(e)}")
            raise


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type((httpx.HTTPError, httpx.TimeoutException))
)
def _send_webhook_request(
    url: str,
    method: str,
    headers: Dict[str, str],
    payload: Dict[str, Any],
    timeout: int
) -> Dict[str, Any]:
    """
    Send HTTP request for webhook with retry logic.

    Args:
        url: Webhook URL
        method: HTTP method
        headers: Request headers
        payload: Request payload
        timeout: Request timeout in seconds

    Returns:
        Response data

    Raises:
        httpx.HTTPError: On HTTP errors
        httpx.TimeoutException: On timeout
    """
    with httpx.Client(timeout=timeout) as client:
        response = client.request(
            method=method,
            url=url,
            json=payload,
            headers=headers
        )

        response_data = {
            "status_code": response.status_code,
            "headers": dict(response.headers),
            "body": None
        }

        # Try to parse JSON response
        try:
            response_data["body"] = response.json()
        except Exception:
            response_data["body"] = response.text

        # Raise for status codes >= 400
        response.raise_for_status()

        return response_data


@app.task(
    name="app.tasks.webhooks.process_webhook_batch",
    bind=True,
    queue="webhooks"
)
def process_webhook_batch(
    self,
    webhooks: List[Dict[str, Any]],
    correlation_id: Optional[str] = None
) -> Dict[str, Any]:
    """
    Process a batch of webhooks in parallel.

    Args:
        webhooks: List of webhook configurations
        correlation_id: Correlation ID for tracking

    Returns:
        Batch processing results
    """
    task_id = current_task.request.id
    logger.info(
        "processing_webhook_batch",
        task_id=task_id,
        webhook_count=len(webhooks),
        correlation_id=correlation_id
    )

    # Create subtasks for each webhook
    job = group(
        send_webhook.s(
            url=webhook.get("url"),
            payload=webhook.get("payload"),
            headers=webhook.get("headers"),
            method=webhook.get("method", "POST"),
            correlation_id=correlation_id,
            metadata=webhook.get("metadata")
        )
        for webhook in webhooks
    )

    # Execute in parallel
    result = job.apply_async()

    # Wait for results (with timeout)
    try:
        results = result.get(timeout=300)  # 5 minutes timeout
        successful = sum(1 for r in results if r.get("success"))
        failed = len(results) - successful

        logger.info(
            "webhook_batch_completed",
            task_id=task_id,
            total=len(webhooks),
            successful=successful,
            failed=failed,
            correlation_id=correlation_id
        )

        return {
            "success": True,
            "correlation_id": correlation_id,
            "total": len(webhooks),
            "successful": successful,
            "failed": failed,
            "results": results
        }

    except Exception as e:
        logger.error(
            "webhook_batch_failed",
            task_id=task_id,
            error=str(e),
            correlation_id=correlation_id
        )
        raise


@app.task(
    name="app.tasks.webhooks.retry_failed_webhook",
    bind=True,
    queue="webhooks"
)
def retry_failed_webhook(
    self,
    original_task_id: str,
    force: bool = False
) -> Dict[str, Any]:
    """
    Retry a failed webhook from history.

    Args:
        original_task_id: Original task ID to retry
        force: Force retry even if max retries exceeded

    Returns:
        Retry result
    """
    logger.info(
        "retrying_failed_webhook",
        original_task_id=original_task_id,
        force=force
    )

    with get_db_session() as session:
        # Find original task
        original = session.query(TaskHistory).filter_by(
            task_id=original_task_id
        ).first()

        if not original:
            logger.error(
                "original_task_not_found",
                original_task_id=original_task_id
            )
            return {
                "success": False,
                "error": "Original task not found"
            }

        if original.status not in [TaskStatus.FAILED, TaskStatus.DEAD_LETTER]:
            logger.warning(
                "task_not_failed",
                original_task_id=original_task_id,
                status=original.status
            )
            return {
                "success": False,
                "error": f"Task is not in failed state: {original.status}"
            }

        # Check retry limit
        if not force and original.retry_count >= original.max_retries:
            logger.warning(
                "max_retries_exceeded",
                original_task_id=original_task_id,
                retry_count=original.retry_count
            )
            return {
                "success": False,
                "error": "Max retries exceeded"
            }

        # Extract webhook details
        kwargs = original.kwargs or {}
        url = kwargs.get("url") or original.webhook_url
        payload = kwargs.get("payload", {})
        headers = kwargs.get("headers")
        method = kwargs.get("method", "POST")

        if not url:
            logger.error(
                "webhook_url_missing",
                original_task_id=original_task_id
            )
            return {
                "success": False,
                "error": "Webhook URL not found"
            }

        # Create new task
        result = send_webhook.apply_async(
            args=[url, payload],
            kwargs={
                "headers": headers,
                "method": method,
                "correlation_id": original.correlation_id,
                "metadata": {
                    "retry_of": original_task_id,
                    "original_created_at": original.created_at.isoformat()
                }
            },
            priority=1  # Higher priority for retries
        )

        # Update original task
        original.metadata = original.metadata or {}
        original.metadata["retried_as"] = result.id
        original.metadata["retry_timestamp"] = datetime.now(timezone.utc).isoformat()
        session.commit()

        logger.info(
            "webhook_retry_scheduled",
            original_task_id=original_task_id,
            new_task_id=result.id
        )

        return {
            "success": True,
            "original_task_id": original_task_id,
            "new_task_id": result.id,
            "url": url
        }


def _move_to_dlq(task_id: str, reason: str):
    """Move task to dead letter queue."""
    with get_db_session() as session:
        history = session.query(TaskHistory).filter_by(task_id=task_id).first()
        if history:
            history.is_dlq = True
            history.dlq_reason = reason
            history.dlq_timestamp = datetime.now(timezone.utc)
            history.status = TaskStatus.DEAD_LETTER
            session.commit()

    logger.warning(
        "task_moved_to_dlq",
        task_id=task_id,
        reason=reason
    )
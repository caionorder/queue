"""
Facebook-related Celery tasks.
"""
import httpx
import structlog
from typing import Dict, Any, Optional
from datetime import datetime, timezone
from celery import current_task
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type
)

from app.celery_app import app
from app.config import settings
from app.models import get_db_session, TaskHistory, TaskStatus, TaskPriority
from app.utils.rate_limiter import RateLimiter, RateLimitExceeded
import redis


logger = structlog.get_logger(__name__)


# Initialize Redis client for rate limiting
redis_client = redis.from_url(settings.redis_url)
facebook_rate_limiter = RateLimiter(
    redis_client,
    key_prefix="facebook_api",
    max_tokens=settings.facebook_rate_limit,
    refill_period=settings.facebook_rate_limit_period
)


@app.task(
    name="app.tasks.facebook.send_facebook_message",
    bind=True,
    queue="facebook",
    max_retries=3,
    default_retry_delay=60
)
def send_facebook_message(
    self,
    recipient_id: str,
    message: Dict[str, Any],
    message_type: str = "text",
    metadata: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    """
    Send a message to Facebook Messenger.

    Args:
        recipient_id: Facebook user ID
        message: Message content
        message_type: Type of message (text, image, template, etc.)
        metadata: Additional metadata

    Returns:
        Response from Facebook API
    """
    task_id = current_task.request.id
    logger.info(
        "sending_facebook_message",
        task_id=task_id,
        recipient_id=recipient_id,
        message_type=message_type
    )

    # Create history entry
    with get_db_session() as session:
        history = TaskHistory(
            task_id=task_id,
            task_name="send_facebook_message",
            queue_name="facebook",
            status=TaskStatus.PROCESSING,
            priority=TaskPriority.NORMAL,
            args=[recipient_id],
            kwargs={"message": message, "message_type": message_type},
            started_at=datetime.now(timezone.utc),
            worker_hostname=current_task.request.hostname,
            metadata=metadata
        )
        session.add(history)
        session.commit()
        history_id = history.id

    try:
        # Check rate limit
        allowed, remaining = facebook_rate_limiter.consume(f"user:{recipient_id}")
        if not allowed:
            retry_after = facebook_rate_limiter.get_retry_after(f"user:{recipient_id}")
            raise self.retry(
                exc=RateLimitExceeded(retry_after),
                countdown=int(retry_after)
            )

        # Prepare request
        url = f"{settings.facebook_api_url}/me/messages"
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {settings.facebook_access_token}"
        }

        payload = {
            "recipient": {"id": recipient_id},
            "message": message,
            "messaging_type": "RESPONSE"
        }

        # Send request with retry logic
        response = _send_facebook_request(url, headers, payload)

        # Update history with success
        with get_db_session() as session:
            history = session.query(TaskHistory).filter_by(id=history_id).first()
            if history:
                history.status = TaskStatus.COMPLETED
                history.completed_at = datetime.now(timezone.utc)
                history.execution_time = (
                    history.completed_at - history.started_at
                ).total_seconds()
                history.result = response
                session.commit()

        logger.info(
            "facebook_message_sent",
            task_id=task_id,
            recipient_id=recipient_id,
            response=response
        )

        return {
            "success": True,
            "recipient_id": recipient_id,
            "message_id": response.get("message_id"),
            "response": response
        }

    except Exception as e:
        logger.error(
            "facebook_message_failed",
            task_id=task_id,
            recipient_id=recipient_id,
            error=str(e)
        )

        # Update history with failure
        with get_db_session() as session:
            history = session.query(TaskHistory).filter_by(id=history_id).first()
            if history:
                history.status = TaskStatus.FAILED
                history.completed_at = datetime.now(timezone.utc)
                history.execution_time = (
                    history.completed_at - history.started_at
                ).total_seconds()
                history.error_message = str(e)
                history.retry_count = self.request.retries
                session.commit()

        # Retry if possible
        if self.request.retries < self.max_retries:
            raise self.retry(exc=e, countdown=60 * (2 ** self.request.retries))
        else:
            # Move to dead letter queue
            _move_to_dlq(task_id, str(e))
            raise


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=4, max=10),
    retry=retry_if_exception_type(httpx.HTTPError)
)
def _send_facebook_request(url: str, headers: Dict[str, str], payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    Send HTTP request to Facebook API with retry logic.

    Args:
        url: API endpoint URL
        headers: Request headers
        payload: Request payload

    Returns:
        Response data

    Raises:
        httpx.HTTPError: On HTTP errors
    """
    with httpx.Client(timeout=30.0) as client:
        response = client.post(url, json=payload, headers=headers)
        response.raise_for_status()
        return response.json()


@app.task(
    name="app.tasks.facebook.process_facebook_webhook",
    bind=True,
    queue="facebook",
    max_retries=5
)
def process_facebook_webhook(
    self,
    webhook_data: Dict[str, Any],
    correlation_id: Optional[str] = None
) -> Dict[str, Any]:
    """
    Process incoming Facebook webhook.

    Args:
        webhook_data: Webhook payload from Facebook
        correlation_id: Correlation ID for tracking

    Returns:
        Processing result
    """
    task_id = current_task.request.id
    logger.info(
        "processing_facebook_webhook",
        task_id=task_id,
        correlation_id=correlation_id,
        webhook_type=webhook_data.get("object")
    )

    # Create history entry
    with get_db_session() as session:
        history = TaskHistory(
            task_id=task_id,
            task_name="process_facebook_webhook",
            queue_name="facebook",
            status=TaskStatus.PROCESSING,
            priority=TaskPriority.HIGH,
            kwargs={"webhook_data": webhook_data},
            started_at=datetime.now(timezone.utc),
            worker_hostname=current_task.request.hostname,
            correlation_id=correlation_id
        )
        session.add(history)
        session.commit()
        history_id = history.id

    try:
        results = []

        # Process each entry in the webhook
        for entry in webhook_data.get("entry", []):
            for event in entry.get("messaging", []):
                # Process individual event
                result = handle_facebook_event.apply_async(
                    args=[event],
                    kwargs={"correlation_id": correlation_id},
                    priority=2  # Higher priority for webhook events
                )
                results.append(result.id)

        # Update history with success
        with get_db_session() as session:
            history = session.query(TaskHistory).filter_by(id=history_id).first()
            if history:
                history.status = TaskStatus.COMPLETED
                history.completed_at = datetime.now(timezone.utc)
                history.execution_time = (
                    history.completed_at - history.started_at
                ).total_seconds()
                history.result = {"subtask_ids": results}
                session.commit()

        logger.info(
            "facebook_webhook_processed",
            task_id=task_id,
            correlation_id=correlation_id,
            subtask_count=len(results)
        )

        return {
            "success": True,
            "correlation_id": correlation_id,
            "subtask_ids": results,
            "events_processed": len(results)
        }

    except Exception as e:
        logger.error(
            "facebook_webhook_failed",
            task_id=task_id,
            correlation_id=correlation_id,
            error=str(e)
        )

        # Update history with failure
        with get_db_session() as session:
            history = session.query(TaskHistory).filter_by(id=history_id).first()
            if history:
                history.status = TaskStatus.FAILED
                history.completed_at = datetime.now(timezone.utc)
                history.error_message = str(e)
                history.retry_count = self.request.retries
                session.commit()

        if self.request.retries < self.max_retries:
            raise self.retry(exc=e, countdown=30 * (2 ** self.request.retries))
        else:
            _move_to_dlq(task_id, str(e))
            raise


@app.task(
    name="app.tasks.facebook.handle_facebook_event",
    bind=True,
    queue="facebook"
)
def handle_facebook_event(
    self,
    event: Dict[str, Any],
    correlation_id: Optional[str] = None
) -> Dict[str, Any]:
    """
    Handle individual Facebook event.

    Args:
        event: Single Facebook event
        correlation_id: Correlation ID for tracking

    Returns:
        Processing result
    """
    task_id = current_task.request.id
    sender_id = event.get("sender", {}).get("id")
    recipient_id = event.get("recipient", {}).get("id")

    logger.info(
        "handling_facebook_event",
        task_id=task_id,
        correlation_id=correlation_id,
        sender_id=sender_id,
        recipient_id=recipient_id
    )

    try:
        # Determine event type and process accordingly
        if "message" in event:
            return _process_message_event(event, correlation_id)
        elif "postback" in event:
            return _process_postback_event(event, correlation_id)
        elif "delivery" in event:
            return _process_delivery_event(event, correlation_id)
        elif "read" in event:
            return _process_read_event(event, correlation_id)
        else:
            logger.warning(
                "unknown_facebook_event",
                task_id=task_id,
                event_type=list(event.keys())
            )
            return {"success": False, "reason": "Unknown event type"}

    except Exception as e:
        logger.error(
            "facebook_event_handler_failed",
            task_id=task_id,
            correlation_id=correlation_id,
            error=str(e)
        )
        raise


def _process_message_event(event: Dict[str, Any], correlation_id: str) -> Dict[str, Any]:
    """Process incoming message event."""
    message = event.get("message", {})
    sender_id = event.get("sender", {}).get("id")

    # Here you would typically:
    # 1. Parse the message
    # 2. Determine intent
    # 3. Generate response
    # 4. Send response back

    # For now, just log and return
    logger.info(
        "message_event_processed",
        sender_id=sender_id,
        message_text=message.get("text"),
        correlation_id=correlation_id
    )

    return {
        "success": True,
        "event_type": "message",
        "sender_id": sender_id,
        "message_id": message.get("mid")
    }


def _process_postback_event(event: Dict[str, Any], correlation_id: str) -> Dict[str, Any]:
    """Process postback event."""
    postback = event.get("postback", {})
    sender_id = event.get("sender", {}).get("id")

    logger.info(
        "postback_event_processed",
        sender_id=sender_id,
        payload=postback.get("payload"),
        correlation_id=correlation_id
    )

    return {
        "success": True,
        "event_type": "postback",
        "sender_id": sender_id,
        "payload": postback.get("payload")
    }


def _process_delivery_event(event: Dict[str, Any], correlation_id: str) -> Dict[str, Any]:
    """Process delivery confirmation event."""
    delivery = event.get("delivery", {})

    logger.info(
        "delivery_event_processed",
        message_ids=delivery.get("mids"),
        watermark=delivery.get("watermark"),
        correlation_id=correlation_id
    )

    return {
        "success": True,
        "event_type": "delivery",
        "message_ids": delivery.get("mids")
    }


def _process_read_event(event: Dict[str, Any], correlation_id: str) -> Dict[str, Any]:
    """Process read receipt event."""
    read = event.get("read", {})

    logger.info(
        "read_event_processed",
        watermark=read.get("watermark"),
        correlation_id=correlation_id
    )

    return {
        "success": True,
        "event_type": "read",
        "watermark": read.get("watermark")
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
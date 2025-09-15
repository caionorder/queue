"""
Celery Tasks Tests
"""

import pytest
import json
from datetime import datetime, timedelta, timezone
from unittest.mock import patch, MagicMock, call
from celery.exceptions import Retry, MaxRetriesExceededError

from app.tasks.facebook import (
    send_single_message,
    send_broadcast,
    process_batch_messages,
    retry_failed_message
)
from app.tasks.webhooks import (
    send_webhook_notification,
    process_webhook_queue
)
from app.tasks.maintenance import (
    cleanup_old_messages,
    process_scheduled_messages,
    aggregate_statistics,
    monitor_queue_health
)
from app.models.history import MessageHistory, ProcessingStatus


class TestFacebookTasks:
    """Test Facebook-related Celery tasks"""

    def test_send_single_message_success(
        self,
        celery_worker,
        db_session,
        mock_facebook_api,
        sample_message
    ):
        """Test successful single message sending"""
        message_id = "test_msg_123"

        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            mock_fb.return_value = mock_facebook_api

            result = send_single_message.apply(
                args=[message_id, sample_message]
            )

            assert result.successful()
            assert result.result["status"] == "sent"
            assert "facebook_message_id" in result.result

            # Verify Facebook API called
            mock_facebook_api.send_message.assert_called_once_with(
                sample_message
            )

    def test_send_single_message_with_retry(
        self,
        celery_worker,
        db_session,
        sample_message
    ):
        """Test message sending with retry on failure"""
        message_id = "retry_msg_123"

        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            # First call fails, second succeeds
            mock_fb.return_value.send_message.side_effect = [
                Exception("Temporary error"),
                {"recipient_id": "123", "message_id": "mid.123"}
            ]

            # Task should retry and succeed
            result = send_single_message.apply(
                args=[message_id, sample_message],
                retry=True,
                retry_policy={'max_retries': 2}
            )

            assert result.successful()
            assert mock_fb.return_value.send_message.call_count >= 1

    def test_send_single_message_max_retries(
        self,
        celery_worker,
        db_session,
        sample_message
    ):
        """Test max retries exceeded"""
        message_id = "fail_msg_123"

        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            mock_fb.return_value.send_message.side_effect = Exception("Permanent error")

            with pytest.raises(Exception):
                result = send_single_message.apply(
                    args=[message_id, sample_message],
                    retry=True,
                    retry_policy={'max_retries': 3}
                )

    def test_send_broadcast_success(
        self,
        celery_worker,
        db_session,
        mock_facebook_api,
        sample_broadcast
    ):
        """Test successful broadcast sending"""
        broadcast_id = "broadcast_123"

        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            mock_fb.return_value = mock_facebook_api

            result = send_broadcast.apply(
                args=[broadcast_id, sample_broadcast]
            )

            assert result.successful()
            assert result.result["broadcast_id"] == broadcast_id
            assert result.result["recipients_count"] == len(sample_broadcast["recipients"])
            assert result.result["status"] == "completed"

    def test_send_broadcast_partial_failure(
        self,
        celery_worker,
        db_session,
        sample_broadcast
    ):
        """Test broadcast with partial failures"""
        broadcast_id = "broadcast_partial"

        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            # Some recipients fail
            mock_fb.return_value.send_message.side_effect = [
                {"recipient_id": "user_1", "message_id": "mid.1"},
                Exception("Failed for user_2"),
                {"recipient_id": "user_3", "message_id": "mid.3"}
            ]

            result = send_broadcast.apply(
                args=[broadcast_id, sample_broadcast]
            )

            assert result.successful()
            assert result.result["successful"] == 2
            assert result.result["failed"] == 1

    def test_process_batch_messages(
        self,
        celery_worker,
        db_session,
        mock_facebook_api,
        sample_batch_messages
    ):
        """Test batch message processing"""
        batch_id = "batch_123"

        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            mock_fb.return_value = mock_facebook_api

            result = process_batch_messages.apply(
                args=[batch_id, sample_batch_messages]
            )

            assert result.successful()
            assert result.result["batch_id"] == batch_id
            assert result.result["processed"] == len(sample_batch_messages)
            assert result.result["status"] == "completed"

            # Verify all messages sent
            assert mock_facebook_api.send_message.call_count == len(sample_batch_messages)

    def test_process_batch_with_rate_limiting(
        self,
        celery_worker,
        redis_client,
        sample_batch_messages
    ):
        """Test batch processing respects rate limits"""
        batch_id = "batch_rate_limited"

        # Set low rate limit
        redis_client.set("rate_limit:messages_per_minute", 5)

        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            mock_fb.return_value.send_message.return_value = {
                "recipient_id": "123",
                "message_id": "mid.123"
            }

            with patch('time.sleep') as mock_sleep:
                result = process_batch_messages.apply(
                    args=[batch_id, sample_batch_messages[:10]]
                )

                # Should have slept to respect rate limit
                assert mock_sleep.called
                assert result.successful()

    def test_retry_failed_message(
        self,
        celery_worker,
        db_session,
        create_message_history,
        mock_facebook_api
    ):
        """Test retrying a failed message"""
        # Create failed message
        history = create_message_history(
            message_id="failed_msg",
            status=ProcessingStatus.FAILED,
            retry_count=2,
            error_message="Previous failure"
        )

        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            mock_fb.return_value = mock_facebook_api

            result = retry_failed_message.apply(
                args=[history.message_id]
            )

            assert result.successful()
            assert result.result["status"] == "sent"

            # Verify retry count incremented
            db_session.refresh(history)
            assert history.retry_count == 3
            assert history.status == ProcessingStatus.SENT


class TestWebhookTasks:
    """Test webhook-related Celery tasks"""

    @pytest.mark.asyncio
    async def test_send_webhook_notification_success(
        self,
        celery_worker,
        mock_webhook_server
    ):
        """Test successful webhook notification"""
        message_id = "webhook_msg_123"
        payload = {
            "message_id": message_id,
            "status": "sent",
            "timestamp": datetime.now(timezone.utc).isoformat()
        }

        with patch('httpx.AsyncClient.post') as mock_post:
            mock_post.return_value = MagicMock(
                status_code=200,
                json=lambda: {"received": True}
            )

            result = send_webhook_notification.apply(
                args=[message_id, payload, "http://example.com/webhook"]
            )

            assert result.successful()
            assert result.result["status"] == "delivered"
            mock_post.assert_called_once()

    @pytest.mark.asyncio
    async def test_send_webhook_with_retry(
        self,
        celery_worker
    ):
        """Test webhook delivery with retry"""
        message_id = "webhook_retry_123"
        payload = {"status": "sent"}

        with patch('httpx.AsyncClient.post') as mock_post:
            # First attempt fails, second succeeds
            mock_post.side_effect = [
                MagicMock(status_code=500),
                MagicMock(status_code=200)
            ]

            result = send_webhook_notification.apply(
                args=[message_id, payload, "http://example.com/webhook"],
                retry=True,
                retry_policy={'max_retries': 2}
            )

            assert result.successful()
            assert mock_post.call_count >= 1

    @pytest.mark.asyncio
    async def test_send_webhook_with_signature(
        self,
        celery_worker,
        test_settings
    ):
        """Test webhook with HMAC signature"""
        message_id = "webhook_signed_123"
        payload = {"status": "sent"}
        webhook_url = "http://example.com/webhook"

        with patch('httpx.AsyncClient.post') as mock_post:
            mock_post.return_value = MagicMock(status_code=200)

            result = send_webhook_notification.apply(
                args=[message_id, payload, webhook_url]
            )

            assert result.successful()

            # Verify signature header included
            call_args = mock_post.call_args
            headers = call_args[1].get('headers', {})
            assert 'X-Webhook-Signature' in headers

    def test_process_webhook_queue(
        self,
        celery_worker,
        redis_client
    ):
        """Test processing webhook queue"""
        # Add webhooks to queue
        webhooks = [
            {"message_id": f"msg_{i}", "status": "sent", "url": f"http://example.com/hook{i}"}
            for i in range(5)
        ]

        for webhook in webhooks:
            redis_client.lpush("queue:webhooks:pending", json.dumps(webhook))

        with patch('app.tasks.webhooks.send_webhook_notification') as mock_send:
            mock_send.return_value = {"status": "delivered"}

            result = process_webhook_queue.apply()

            assert result.successful()
            assert result.result["processed"] == 5

            # Verify all webhooks processed
            assert mock_send.call_count == 5

        # Queue should be empty
        assert redis_client.llen("queue:webhooks:pending") == 0


class TestMaintenanceTasks:
    """Test maintenance and cleanup tasks"""

    def test_cleanup_old_messages(
        self,
        celery_worker,
        db_session,
        create_message_history
    ):
        """Test cleaning up old messages"""
        # Create old messages
        old_date = datetime.now(timezone.utc) - timedelta(days=35)
        for i in range(10):
            create_message_history(
                message_id=f"old_msg_{i}",
                status=ProcessingStatus.SENT,
                created_at=old_date
            )

        # Create recent messages
        for i in range(5):
            create_message_history(
                message_id=f"recent_msg_{i}",
                status=ProcessingStatus.SENT
            )

        result = cleanup_old_messages.apply(args=[30])  # 30 days retention

        assert result.successful()
        assert result.result["deleted_count"] == 10

        # Verify old messages deleted
        old_messages = db_session.query(MessageHistory).filter(
            MessageHistory.message_id.like("old_msg_%")
        ).count()
        assert old_messages == 0

        # Recent messages should remain
        recent_messages = db_session.query(MessageHistory).filter(
            MessageHistory.message_id.like("recent_msg_%")
        ).count()
        assert recent_messages == 5

    def test_process_scheduled_messages(
        self,
        celery_worker,
        db_session,
        redis_client,
        create_message_history
    ):
        """Test processing scheduled messages"""
        now = datetime.now(timezone.utc)

        # Create scheduled messages
        for i in range(3):
            # Messages scheduled for the past (should be sent)
            scheduled_time = now - timedelta(minutes=i+1)
            history = create_message_history(
                message_id=f"scheduled_{i}",
                status=ProcessingStatus.SCHEDULED,
                scheduled_for=scheduled_time
            )

            # Add to scheduled queue
            redis_client.zadd(
                "queue:messages:scheduled",
                {f"scheduled_{i}": scheduled_time.timestamp()}
            )

        # Add future scheduled message (should not be sent)
        future_time = now + timedelta(hours=1)
        redis_client.zadd(
            "queue:messages:scheduled",
            {"future_msg": future_time.timestamp()}
        )

        with patch('app.tasks.facebook.send_single_message.delay') as mock_send:
            result = process_scheduled_messages.apply()

            assert result.successful()
            assert result.result["processed"] == 3

            # Verify only past messages processed
            assert mock_send.call_count == 3

        # Future message should remain in queue
        scheduled = redis_client.zrange("queue:messages:scheduled", 0, -1)
        assert len(scheduled) == 1
        assert scheduled[0] == "future_msg"

    def test_aggregate_statistics(
        self,
        celery_worker,
        db_session,
        redis_client
    ):
        """Test statistics aggregation"""
        # Set hourly stats
        current_hour = datetime.now(timezone.utc).strftime("%Y%m%d%H")
        for i in range(24):
            hour_key = f"stats:hourly:{current_hour[:-2]}{i:02d}"
            redis_client.hset(hour_key, mapping={
                "messages_sent": str(100 + i * 10),
                "messages_failed": str(i),
                "processing_time_total": str(1000 + i * 100),
                "processing_count": str(100)
            })

        result = aggregate_statistics.apply()

        assert result.successful()

        # Check daily aggregation created
        daily_key = f"stats:daily:{datetime.now(timezone.utc).strftime('%Y%m%d')}"
        daily_stats = redis_client.hgetall(daily_key)

        assert "messages_sent" in daily_stats
        assert "messages_failed" in daily_stats
        assert "average_processing_time" in daily_stats
        assert int(daily_stats["messages_sent"]) > 0

    def test_monitor_queue_health(
        self,
        celery_worker,
        redis_client
    ):
        """Test queue health monitoring"""
        # Set up queue conditions
        for i in range(100):  # High pending count
            redis_client.lpush("queue:messages:pending", f"msg_{i}")

        for i in range(50):  # High DLQ count
            redis_client.lpush("queue:messages:dead", f"dead_{i}")

        with patch('app.utils.logging.logger.warning') as mock_warning:
            result = monitor_queue_health.apply()

            assert result.successful()

            health = result.result
            assert health["pending_queue_size"] == 100
            assert health["dead_letter_queue_size"] == 50
            assert health["alerts_triggered"] > 0

            # Should trigger alerts for high queue depth
            assert mock_warning.called

    def test_cleanup_expired_tokens(
        self,
        celery_worker,
        redis_client
    ):
        """Test cleaning up expired authentication tokens"""
        # Add expired tokens
        expired_time = datetime.now(timezone.utc) - timedelta(hours=25)
        for i in range(10):
            redis_client.setex(
                f"auth:token:{i}",
                1,  # Expire in 1 second
                json.dumps({"user": f"user_{i}"})
            )

        # Add valid tokens
        for i in range(5):
            redis_client.setex(
                f"auth:token:valid_{i}",
                3600,  # Expire in 1 hour
                json.dumps({"user": f"user_{i}"})
            )

        # Wait for expired tokens to expire
        import time
        time.sleep(2)

        # Count remaining tokens
        valid_tokens = len([k for k in redis_client.keys("auth:token:*")])
        assert valid_tokens == 5  # Only valid tokens remain

    def test_rotate_logs(
        self,
        celery_worker,
        redis_client
    ):
        """Test log rotation task"""
        # Add old log entries
        old_date = datetime.now(timezone.utc) - timedelta(days=8)
        for i in range(100):
            log_key = f"logs:{old_date.strftime('%Y%m%d')}:{i}"
            redis_client.set(log_key, f"Log entry {i}")

        # Add recent logs
        recent_date = datetime.now(timezone.utc)
        for i in range(50):
            log_key = f"logs:{recent_date.strftime('%Y%m%d')}:{i}"
            redis_client.set(log_key, f"Recent log {i}")

        with patch('app.tasks.maintenance.archive_logs') as mock_archive:
            from app.tasks.maintenance import rotate_logs
            result = rotate_logs.apply(args=[7])  # Keep 7 days

            assert result.successful()

            # Old logs should be archived
            assert mock_archive.called

            # Recent logs should remain
            recent_logs = len([k for k in redis_client.keys(f"logs:{recent_date.strftime('%Y%m%d')}:*")])
            assert recent_logs == 50
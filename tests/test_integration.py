"""
End-to-End Integration Tests for Queue Service
"""

import pytest
import asyncio
import time
import json
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Any
from unittest.mock import patch, MagicMock

from app.models.history import MessageHistory, ProcessingStatus
from app.tasks.facebook import (
    send_single_message,
    send_broadcast,
    process_batch_messages
)
from app.tasks.webhooks import send_webhook_notification


class TestE2EIntegration:
    """End-to-end integration tests"""

    @pytest.mark.asyncio
    async def test_complete_message_flow(
        self,
        authenticated_client,
        db_session,
        redis_client,
        mock_facebook_api,
        mock_webhook_server,
        sample_message
    ):
        """Test complete message flow from enqueue to delivery"""
        # 1. Enqueue message via API
        response = authenticated_client.post(
            "/api/v1/messages/send",
            json=sample_message
        )
        assert response.status_code == 202
        data = response.json()
        message_id = data["message_id"]
        assert data["status"] == "queued"

        # 2. Verify message in Redis queue
        queue_length = redis_client.llen("queue:messages:pending")
        assert queue_length > 0

        # 3. Check message history created
        history = db_session.query(MessageHistory).filter_by(
            message_id=message_id
        ).first()
        assert history is not None
        assert history.status == ProcessingStatus.PENDING

        # 4. Process message with Celery task
        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            mock_fb.return_value = mock_facebook_api

            # Execute task
            result = send_single_message.apply(
                args=[message_id, sample_message]
            )
            assert result.successful()

        # 5. Verify message history updated
        db_session.refresh(history)
        assert history.status == ProcessingStatus.SENT
        assert history.facebook_message_id is not None

        # 6. Check webhook notification sent
        webhooks = mock_webhook_server.get_webhooks(message_id)
        assert len(webhooks) > 0
        webhook_data = webhooks[0]["data"]
        assert webhook_data["status"] == "sent"
        assert webhook_data["message_id"] == message_id

        # 7. Verify Redis cleanup
        pending_count = redis_client.llen("queue:messages:pending")
        assert pending_count == 0

        # 8. Check statistics updated
        stats_key = f"stats:daily:{datetime.now(timezone.utc).strftime('%Y%m%d')}"
        stats = redis_client.hgetall(stats_key)
        assert int(stats.get("messages_sent", 0)) > 0

    @pytest.mark.asyncio
    async def test_broadcast_flow(
        self,
        authenticated_client,
        db_session,
        redis_client,
        mock_facebook_api,
        sample_broadcast
    ):
        """Test broadcast flow with multiple recipients"""
        # 1. Create broadcast via API
        response = authenticated_client.post(
            "/api/v1/broadcasts/create",
            json=sample_broadcast
        )
        assert response.status_code == 202
        broadcast_id = response.json()["broadcast_id"]

        # 2. Verify broadcast job in queue
        queue_key = "queue:broadcasts:pending"
        broadcast_data = redis_client.lpop(queue_key)
        assert broadcast_data is not None

        # 3. Process broadcast
        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            mock_fb.return_value = mock_facebook_api

            result = send_broadcast.apply(
                args=[broadcast_id, sample_broadcast]
            )
            assert result.successful()

        # 4. Check individual messages created
        messages = db_session.query(MessageHistory).filter_by(
            broadcast_id=broadcast_id
        ).all()
        assert len(messages) == len(sample_broadcast["recipients"])

        # 5. Verify all messages sent
        for message in messages:
            assert message.status == ProcessingStatus.SENT

        # 6. Check broadcast statistics
        stats = redis_client.hgetall(f"broadcast:{broadcast_id}:stats")
        assert int(stats["total"]) == len(sample_broadcast["recipients"])
        assert int(stats["sent"]) == len(sample_broadcast["recipients"])
        assert int(stats["failed"]) == 0

    @pytest.mark.asyncio
    async def test_batch_processing(
        self,
        authenticated_client,
        db_session,
        redis_client,
        mock_facebook_api,
        sample_batch_messages
    ):
        """Test batch message processing"""
        # 1. Send batch request
        response = authenticated_client.post(
            "/api/v1/messages/batch",
            json={"messages": sample_batch_messages}
        )
        assert response.status_code == 202
        batch_id = response.json()["batch_id"]

        # 2. Process batch
        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            mock_fb.return_value = mock_facebook_api

            result = process_batch_messages.apply(
                args=[batch_id, sample_batch_messages]
            )
            assert result.successful()

        # 3. Verify all messages processed
        messages = db_session.query(MessageHistory).filter_by(
            batch_id=batch_id
        ).all()
        assert len(messages) == len(sample_batch_messages)

        # 4. Check batch completion
        batch_status = redis_client.hgetall(f"batch:{batch_id}:status")
        assert batch_status["completed"] == "true"
        assert int(batch_status["processed"]) == len(sample_batch_messages)

    @pytest.mark.asyncio
    async def test_error_handling_and_retry(
        self,
        authenticated_client,
        db_session,
        redis_client,
        celery_worker,
        sample_message
    ):
        """Test error handling and retry mechanism"""
        # 1. Enqueue message
        response = authenticated_client.post(
            "/api/v1/messages/send",
            json=sample_message
        )
        message_id = response.json()["message_id"]

        # 2. Simulate Facebook API error
        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            mock_fb.return_value.send_message.side_effect = [
                Exception("API Error"),  # First attempt fails
                Exception("API Error"),  # Second attempt fails
                {"recipient_id": "123", "message_id": "mid.123"}  # Third succeeds
            ]

            # Process with retries
            result = send_single_message.apply(
                args=[message_id, sample_message],
                retry=True,
                retry_policy={
                    'max_retries': 3,
                    'interval_start': 0.1,
                    'interval_step': 0.1,
                    'interval_max': 0.5,
                }
            )

        # 3. Check retry attempts recorded
        history = db_session.query(MessageHistory).filter_by(
            message_id=message_id
        ).first()
        assert history.retry_count == 2  # Two failures before success
        assert history.status == ProcessingStatus.SENT

        # 4. Verify error logs
        error_logs = redis_client.lrange(f"errors:{message_id}", 0, -1)
        assert len(error_logs) == 2  # Two error attempts logged

    @pytest.mark.asyncio
    async def test_rate_limiting(
        self,
        authenticated_client,
        redis_client,
        test_settings
    ):
        """Test rate limiting functionality"""
        # Set low rate limit for testing
        test_settings.rate_limit_per_minute = 5

        # Send multiple requests quickly
        responses = []
        for i in range(10):
            response = authenticated_client.post(
                "/api/v1/messages/send",
                json={
                    "recipient_id": f"user_{i}",
                    "message": {"text": f"Message {i}"}
                }
            )
            responses.append(response)

        # First 5 should succeed
        for i in range(5):
            assert responses[i].status_code == 202

        # Next 5 should be rate limited
        for i in range(5, 10):
            assert responses[i].status_code == 429
            assert "rate limit" in responses[i].json()["detail"].lower()

    @pytest.mark.asyncio
    async def test_webhook_delivery_and_retry(
        self,
        authenticated_client,
        db_session,
        mock_webhook_server,
        sample_message
    ):
        """Test webhook delivery with retry logic"""
        # Configure webhook URL
        sample_message["webhook_url"] = "http://localhost:8000/webhook"

        # 1. Send message
        response = authenticated_client.post(
            "/api/v1/messages/send",
            json=sample_message
        )
        message_id = response.json()["message_id"]

        # 2. Simulate webhook failure then success
        mock_webhook_server.response_status = 500  # First attempt fails

        with patch('httpx.AsyncClient.post') as mock_post:
            mock_post.side_effect = [
                MagicMock(status_code=500),  # First attempt
                MagicMock(status_code=500),  # Second attempt
                MagicMock(status_code=200)   # Third attempt succeeds
            ]

            # Process webhook
            result = send_webhook_notification.apply(
                args=[message_id, {"status": "sent"}],
                retry=True,
                retry_policy={'max_retries': 3}
            )

        # 3. Verify webhook delivery recorded
        webhook_log = redis_client.hgetall(f"webhook:{message_id}:log")
        assert webhook_log["delivered"] == "true"
        assert int(webhook_log["attempts"]) == 3

    @pytest.mark.asyncio
    async def test_scheduled_message(
        self,
        authenticated_client,
        db_session,
        redis_client,
        sample_message
    ):
        """Test scheduled message delivery"""
        # Schedule message for 5 seconds from now
        scheduled_time = datetime.now(timezone.utc) + timedelta(seconds=5)
        sample_message["scheduled_time"] = scheduled_time.isoformat()

        # 1. Send scheduled message
        response = authenticated_client.post(
            "/api/v1/messages/schedule",
            json=sample_message
        )
        assert response.status_code == 202
        message_id = response.json()["message_id"]

        # 2. Verify message is scheduled, not sent
        history = db_session.query(MessageHistory).filter_by(
            message_id=message_id
        ).first()
        assert history.status == ProcessingStatus.SCHEDULED
        assert history.scheduled_for is not None

        # 3. Check scheduled queue
        scheduled_messages = redis_client.zrange(
            "queue:messages:scheduled",
            0,
            -1,
            withscores=True
        )
        assert len(scheduled_messages) > 0

        # 4. Wait for scheduled time
        time.sleep(6)

        # 5. Process scheduled messages
        # In real scenario, this would be done by a periodic task
        from app.tasks.maintenance import process_scheduled_messages
        process_scheduled_messages.apply()

        # 6. Verify message sent
        db_session.refresh(history)
        assert history.status == ProcessingStatus.SENT

    @pytest.mark.asyncio
    async def test_dead_letter_queue(
        self,
        authenticated_client,
        db_session,
        redis_client,
        sample_message
    ):
        """Test dead letter queue for permanently failed messages"""
        # 1. Send message
        response = authenticated_client.post(
            "/api/v1/messages/send",
            json=sample_message
        )
        message_id = response.json()["message_id"]

        # 2. Simulate permanent failure
        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            mock_fb.return_value.send_message.side_effect = Exception("Permanent Error")

            # Exhaust all retries
            for _ in range(4):  # More than max retries
                try:
                    send_single_message.apply(
                        args=[message_id, sample_message]
                    )
                except Exception:
                    pass

        # 3. Check message moved to DLQ
        dlq_messages = redis_client.lrange("queue:messages:dead", 0, -1)
        assert len(dlq_messages) == 1

        # 4. Verify message status
        history = db_session.query(MessageHistory).filter_by(
            message_id=message_id
        ).first()
        assert history.status == ProcessingStatus.FAILED
        assert history.error_message is not None

        # 5. Test DLQ recovery
        response = authenticated_client.post(
            f"/api/v1/messages/{message_id}/retry"
        )
        assert response.status_code in [200, 202]

        # Message should be back in pending queue
        pending = redis_client.llen("queue:messages:pending")
        assert pending > 0

    @pytest.mark.asyncio
    async def test_statistics_aggregation(
        self,
        authenticated_client,
        redis_client,
        sample_batch_messages
    ):
        """Test statistics collection and aggregation"""
        # 1. Send multiple messages
        for message in sample_batch_messages[:5]:
            authenticated_client.post(
                "/api/v1/messages/send",
                json=message
            )

        # 2. Process messages (mock successful delivery)
        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            mock_fb.return_value.send_message.return_value = {
                "recipient_id": "123",
                "message_id": "mid.123"
            }

            # Process all pending messages
            while redis_client.llen("queue:messages:pending") > 0:
                message_data = redis_client.lpop("queue:messages:pending")
                if message_data:
                    msg = json.loads(message_data)
                    send_single_message.apply(args=[msg["id"], msg])

        # 3. Get statistics
        response = authenticated_client.get("/api/v1/stats/today")
        assert response.status_code == 200
        stats = response.json()

        assert stats["messages_sent"] >= 5
        assert stats["messages_failed"] == 0
        assert "average_processing_time" in stats

        # 4. Get hourly breakdown
        response = authenticated_client.get("/api/v1/stats/hourly")
        assert response.status_code == 200
        hourly_stats = response.json()
        assert len(hourly_stats) > 0

    @pytest.mark.asyncio
    async def test_concurrent_processing(
        self,
        authenticated_client,
        db_session,
        redis_client,
        mock_facebook_api
    ):
        """Test concurrent message processing"""
        # 1. Create many messages
        messages = []
        for i in range(50):
            response = authenticated_client.post(
                "/api/v1/messages/send",
                json={
                    "recipient_id": f"user_{i}",
                    "message": {"text": f"Concurrent message {i}"}
                }
            )
            messages.append(response.json()["message_id"])

        # 2. Process concurrently with multiple workers
        with patch('app.tasks.facebook.FacebookAPI') as mock_fb:
            mock_fb.return_value = mock_facebook_api

            # Simulate concurrent processing
            tasks = []
            for msg_id in messages:
                task = send_single_message.s(
                    msg_id,
                    {"recipient_id": f"user_{msg_id}", "message": {"text": "Test"}}
                )
                tasks.append(task)

            # Execute all tasks
            from celery import group
            job = group(tasks)
            result = job.apply_async()
            result.get(timeout=30)

        # 3. Verify all messages processed
        processed = db_session.query(MessageHistory).filter(
            MessageHistory.message_id.in_(messages)
        ).all()
        assert len(processed) == 50

        # 4. Check no messages lost or duplicated
        processed_ids = {m.message_id for m in processed}
        assert processed_ids == set(messages)
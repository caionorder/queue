"""
FastAPI API Endpoint Tests
"""

import pytest
import json
from datetime import datetime, timedelta, timezone
from typing import Dict, Any
from unittest.mock import patch, MagicMock

from fastapi import status
from app.models.history import ProcessingStatus


class TestAPIEndpoints:
    """Test FastAPI endpoints"""

    # ============= Authentication Tests =============

    def test_api_requires_authentication(self, api_client):
        """Test that API requires authentication"""
        response = api_client.post("/api/v1/messages/send", json={})
        assert response.status_code == status.HTTP_401_UNAUTHORIZED

    def test_invalid_api_key(self, api_client):
        """Test invalid API key rejection"""
        api_client.headers = {"X-API-Key": "invalid_key"}
        response = api_client.post("/api/v1/messages/send", json={})
        assert response.status_code == status.HTTP_401_UNAUTHORIZED

    def test_valid_authentication(self, authenticated_client):
        """Test valid authentication"""
        response = authenticated_client.get("/api/v1/health")
        assert response.status_code == status.HTTP_200_OK

    # ============= Message Endpoints =============

    def test_send_single_message(self, authenticated_client, sample_message):
        """Test sending a single message"""
        response = authenticated_client.post(
            "/api/v1/messages/send",
            json=sample_message
        )

        assert response.status_code == status.HTTP_202_ACCEPTED
        data = response.json()
        assert "message_id" in data
        assert data["status"] == "queued"
        assert "queue_position" in data

    def test_send_message_validation(self, authenticated_client):
        """Test message validation"""
        # Missing required fields
        response = authenticated_client.post(
            "/api/v1/messages/send",
            json={"message": {"text": "Hello"}}  # Missing recipient_id
        )
        assert response.status_code == status.HTTP_422_UNPROCESSABLE_ENTITY

        # Invalid recipient ID format
        response = authenticated_client.post(
            "/api/v1/messages/send",
            json={
                "recipient_id": "",  # Empty recipient
                "message": {"text": "Hello"}
            }
        )
        assert response.status_code == status.HTTP_422_UNPROCESSABLE_ENTITY

    def test_get_message_status(
        self,
        authenticated_client,
        db_session,
        create_message_history
    ):
        """Test getting message status"""
        # Create message history
        history = create_message_history(
            message_id="test_123",
            status=ProcessingStatus.SENT
        )

        response = authenticated_client.get(
            f"/api/v1/messages/{history.message_id}/status"
        )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["message_id"] == "test_123"
        assert data["status"] == "sent"
        assert "created_at" in data
        assert "updated_at" in data

    def test_get_nonexistent_message(self, authenticated_client):
        """Test getting status of nonexistent message"""
        response = authenticated_client.get(
            "/api/v1/messages/nonexistent_123/status"
        )
        assert response.status_code == status.HTTP_404_NOT_FOUND

    def test_retry_failed_message(
        self,
        authenticated_client,
        db_session,
        create_message_history,
        redis_client
    ):
        """Test retrying a failed message"""
        # Create failed message
        history = create_message_history(
            message_id="failed_123",
            status=ProcessingStatus.FAILED,
            error_message="API Error"
        )

        response = authenticated_client.post(
            f"/api/v1/messages/{history.message_id}/retry"
        )

        assert response.status_code == status.HTTP_202_ACCEPTED
        data = response.json()
        assert data["message"] == "Message queued for retry"
        assert data["message_id"] == "failed_123"

        # Check message added to queue
        queue_length = redis_client.llen("queue:messages:pending")
        assert queue_length > 0

    def test_cancel_pending_message(
        self,
        authenticated_client,
        db_session,
        create_message_history
    ):
        """Test canceling a pending message"""
        history = create_message_history(
            message_id="pending_123",
            status=ProcessingStatus.PENDING
        )

        response = authenticated_client.post(
            f"/api/v1/messages/{history.message_id}/cancel"
        )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["message"] == "Message cancelled"

        # Verify status updated
        db_session.refresh(history)
        assert history.status == ProcessingStatus.CANCELLED

    # ============= Batch Endpoints =============

    def test_send_batch_messages(
        self,
        authenticated_client,
        sample_batch_messages
    ):
        """Test sending batch messages"""
        response = authenticated_client.post(
            "/api/v1/messages/batch",
            json={"messages": sample_batch_messages}
        )

        assert response.status_code == status.HTTP_202_ACCEPTED
        data = response.json()
        assert "batch_id" in data
        assert data["total_messages"] == len(sample_batch_messages)
        assert data["status"] == "processing"

    def test_batch_size_limit(self, authenticated_client):
        """Test batch size limits"""
        # Create oversized batch
        large_batch = [
            {
                "recipient_id": f"user_{i}",
                "message": {"text": f"Message {i}"}
            }
            for i in range(1001)  # Exceeds limit
        ]

        response = authenticated_client.post(
            "/api/v1/messages/batch",
            json={"messages": large_batch}
        )

        assert response.status_code == status.HTTP_400_BAD_REQUEST
        assert "batch size" in response.json()["detail"].lower()

    def test_get_batch_status(
        self,
        authenticated_client,
        redis_client
    ):
        """Test getting batch processing status"""
        batch_id = "batch_123"

        # Set batch status in Redis
        redis_client.hset(f"batch:{batch_id}:status", mapping={
            "total": "100",
            "processed": "75",
            "failed": "5",
            "completed": "false"
        })

        response = authenticated_client.get(
            f"/api/v1/batches/{batch_id}/status"
        )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["batch_id"] == batch_id
        assert data["total"] == 100
        assert data["processed"] == 75
        assert data["failed"] == 5
        assert data["completed"] is False

    # ============= Broadcast Endpoints =============

    def test_create_broadcast(
        self,
        authenticated_client,
        sample_broadcast
    ):
        """Test creating a broadcast"""
        response = authenticated_client.post(
            "/api/v1/broadcasts/create",
            json=sample_broadcast
        )

        assert response.status_code == status.HTTP_202_ACCEPTED
        data = response.json()
        assert "broadcast_id" in data
        assert data["recipient_count"] == len(sample_broadcast["recipients"])
        assert data["status"] == "scheduled"

    def test_broadcast_validation(self, authenticated_client):
        """Test broadcast validation"""
        # No recipients
        response = authenticated_client.post(
            "/api/v1/broadcasts/create",
            json={
                "campaign_id": "test",
                "message_creative": {"messages": [{"text": "Test"}]},
                "recipients": []  # Empty recipients
            }
        )
        assert response.status_code == status.HTTP_400_BAD_REQUEST

    def test_get_broadcast_status(
        self,
        authenticated_client,
        redis_client
    ):
        """Test getting broadcast status"""
        broadcast_id = "broadcast_123"

        # Set broadcast status
        redis_client.hset(f"broadcast:{broadcast_id}:stats", mapping={
            "total": "1000",
            "sent": "950",
            "failed": "50",
            "status": "completed"
        })

        response = authenticated_client.get(
            f"/api/v1/broadcasts/{broadcast_id}/status"
        )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["broadcast_id"] == broadcast_id
        assert data["total"] == 1000
        assert data["sent"] == 950
        assert data["failed"] == 50
        assert data["status"] == "completed"

    def test_cancel_broadcast(
        self,
        authenticated_client,
        redis_client
    ):
        """Test canceling a broadcast"""
        broadcast_id = "broadcast_456"

        # Set broadcast as in progress
        redis_client.hset(f"broadcast:{broadcast_id}:stats", mapping={
            "status": "processing"
        })

        response = authenticated_client.post(
            f"/api/v1/broadcasts/{broadcast_id}/cancel"
        )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["message"] == "Broadcast cancelled"

        # Verify status updated
        status = redis_client.hget(f"broadcast:{broadcast_id}:stats", "status")
        assert status == "cancelled"

    # ============= Schedule Endpoints =============

    def test_schedule_message(
        self,
        authenticated_client,
        sample_message
    ):
        """Test scheduling a message"""
        scheduled_time = datetime.now(timezone.utc) + timedelta(hours=1)
        sample_message["scheduled_time"] = scheduled_time.isoformat()

        response = authenticated_client.post(
            "/api/v1/messages/schedule",
            json=sample_message
        )

        assert response.status_code == status.HTTP_202_ACCEPTED
        data = response.json()
        assert "message_id" in data
        assert data["status"] == "scheduled"
        assert "scheduled_for" in data

    def test_schedule_validation(self, authenticated_client, sample_message):
        """Test schedule time validation"""
        # Past time
        past_time = datetime.now(timezone.utc) - timedelta(hours=1)
        sample_message["scheduled_time"] = past_time.isoformat()

        response = authenticated_client.post(
            "/api/v1/messages/schedule",
            json=sample_message
        )
        assert response.status_code == status.HTTP_400_BAD_REQUEST
        assert "past" in response.json()["detail"].lower()

    def test_get_scheduled_messages(
        self,
        authenticated_client,
        redis_client
    ):
        """Test getting list of scheduled messages"""
        # Add scheduled messages to Redis
        now = datetime.now(timezone.utc)
        for i in range(5):
            scheduled_time = now + timedelta(hours=i+1)
            redis_client.zadd(
                "queue:messages:scheduled",
                {f"msg_{i}": scheduled_time.timestamp()}
            )

        response = authenticated_client.get("/api/v1/messages/scheduled")

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert len(data["messages"]) == 5
        assert all("message_id" in msg for msg in data["messages"])
        assert all("scheduled_for" in msg for msg in data["messages"])

    # ============= Statistics Endpoints =============

    def test_get_daily_stats(
        self,
        authenticated_client,
        redis_client
    ):
        """Test getting daily statistics"""
        today = datetime.now(timezone.utc).strftime("%Y%m%d")
        stats_key = f"stats:daily:{today}"

        redis_client.hset(stats_key, mapping={
            "messages_sent": "1500",
            "messages_failed": "50",
            "broadcasts_sent": "5",
            "average_processing_time": "1.23",
            "total_recipients": "10000"
        })

        response = authenticated_client.get("/api/v1/stats/today")

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["messages_sent"] == 1500
        assert data["messages_failed"] == 50
        assert data["success_rate"] > 0

    def test_get_hourly_stats(
        self,
        authenticated_client,
        redis_client
    ):
        """Test getting hourly statistics"""
        current_hour = datetime.now(timezone.utc).strftime("%Y%m%d%H")

        for i in range(24):
            hour_key = f"stats:hourly:{current_hour[:-2]}{i:02d}"
            redis_client.hset(hour_key, mapping={
                "messages_sent": str(100 + i * 10),
                "messages_failed": str(i),
            })

        response = authenticated_client.get("/api/v1/stats/hourly")

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert len(data) > 0
        assert all("hour" in stat for stat in data)
        assert all("messages_sent" in stat for stat in data)

    def test_get_stats_by_date_range(
        self,
        authenticated_client,
        redis_client
    ):
        """Test getting statistics by date range"""
        start_date = datetime.now(timezone.utc) - timedelta(days=7)
        end_date = datetime.now(timezone.utc)

        # Add stats for multiple days
        for i in range(8):
            date = start_date + timedelta(days=i)
            date_key = date.strftime("%Y%m%d")
            redis_client.hset(f"stats:daily:{date_key}", mapping={
                "messages_sent": str(1000 + i * 100),
                "messages_failed": str(10 + i),
            })

        response = authenticated_client.get(
            "/api/v1/stats/range",
            params={
                "start_date": start_date.isoformat(),
                "end_date": end_date.isoformat()
            }
        )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert len(data["daily_stats"]) == 8
        assert "total_messages" in data
        assert "total_failed" in data

    # ============= Queue Management Endpoints =============

    def test_get_queue_status(
        self,
        authenticated_client,
        redis_client
    ):
        """Test getting queue status"""
        # Add messages to different queues
        for i in range(10):
            redis_client.lpush("queue:messages:pending", f"msg_{i}")
        for i in range(5):
            redis_client.lpush("queue:messages:processing", f"msg_{i}")
        for i in range(3):
            redis_client.lpush("queue:messages:dead", f"msg_{i}")

        response = authenticated_client.get("/api/v1/queues/status")

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["pending"] == 10
        assert data["processing"] == 5
        assert data["dead_letter"] == 3

    def test_purge_queue(
        self,
        authenticated_client,
        redis_client
    ):
        """Test purging a queue"""
        # Add messages to dead letter queue
        for i in range(10):
            redis_client.lpush("queue:messages:dead", f"msg_{i}")

        response = authenticated_client.post(
            "/api/v1/queues/dead/purge"
        )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["messages_removed"] == 10

        # Verify queue is empty
        queue_length = redis_client.llen("queue:messages:dead")
        assert queue_length == 0

    def test_reprocess_dead_letter_queue(
        self,
        authenticated_client,
        redis_client
    ):
        """Test reprocessing dead letter queue"""
        # Add messages to DLQ
        for i in range(5):
            redis_client.lpush("queue:messages:dead", json.dumps({
                "message_id": f"dead_{i}",
                "recipient_id": f"user_{i}",
                "message": {"text": f"Message {i}"}
            }))

        response = authenticated_client.post(
            "/api/v1/queues/dead/reprocess"
        )

        assert response.status_code == status.HTTP_202_ACCEPTED
        data = response.json()
        assert data["messages_reprocessed"] == 5

        # Verify messages moved to pending queue
        pending = redis_client.llen("queue:messages:pending")
        assert pending == 5
        dlq = redis_client.llen("queue:messages:dead")
        assert dlq == 0

    # ============= Health & Monitoring Endpoints =============

    def test_health_check(self, authenticated_client):
        """Test health check endpoint"""
        response = authenticated_client.get("/api/v1/health")

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["status"] == "healthy"
        assert "database" in data
        assert "redis" in data
        assert "celery" in data

    def test_readiness_check(
        self,
        authenticated_client,
        db_session,
        redis_client
    ):
        """Test readiness check"""
        response = authenticated_client.get("/api/v1/ready")

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert data["ready"] is True
        assert data["database_ready"] is True
        assert data["redis_ready"] is True
        assert data["celery_ready"] is True

    def test_metrics_endpoint(
        self,
        authenticated_client,
        redis_client
    ):
        """Test metrics endpoint for monitoring"""
        # Set some metrics
        redis_client.hset("metrics:current", mapping={
            "queue_depth": "100",
            "processing_rate": "50.5",
            "error_rate": "0.02",
            "active_workers": "4"
        })

        response = authenticated_client.get("/api/v1/metrics")

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert "queue_depth" in data
        assert "processing_rate" in data
        assert "error_rate" in data
        assert "active_workers" in data
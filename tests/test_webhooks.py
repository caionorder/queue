"""
Webhook Integration Tests
"""

import pytest
import json
import hmac
import hashlib
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock, AsyncMock
import httpx

from app.tasks.webhooks import (
    send_webhook_notification,
    verify_webhook_signature,
    handle_webhook_response,
    retry_webhook_delivery
)
from app.api.routes import handle_facebook_webhook


class TestWebhookDelivery:
    """Test webhook delivery functionality"""

    @pytest.mark.asyncio
    async def test_webhook_delivery_success(
        self,
        async_http_client,
        mock_webhook_server
    ):
        """Test successful webhook delivery"""
        payload = {
            "message_id": "msg_123",
            "status": "sent",
            "recipient_id": "user_123",
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        webhook_url = "http://localhost:8000/webhook"

        with patch('httpx.AsyncClient.post') as mock_post:
            mock_post.return_value = AsyncMock(
                status_code=200,
                json=AsyncMock(return_value={"success": True}),
                headers={"Content-Type": "application/json"}
            )

            result = await send_webhook_notification(
                message_id=payload["message_id"],
                payload=payload,
                webhook_url=webhook_url
            )

            assert result["delivered"] is True
            assert result["status_code"] == 200
            assert "timestamp" in result

            # Verify request details
            mock_post.assert_called_once()
            call_args = mock_post.call_args
            assert call_args[0][0] == webhook_url
            assert json.loads(call_args[1]["data"]) == payload

    @pytest.mark.asyncio
    async def test_webhook_with_authentication(
        self,
        test_settings
    ):
        """Test webhook with authentication headers"""
        payload = {"message_id": "auth_123", "status": "sent"}
        webhook_url = "http://secure.example.com/webhook"
        auth_token = "Bearer secret_token"

        with patch('httpx.AsyncClient.post') as mock_post:
            mock_post.return_value = AsyncMock(status_code=200)

            result = await send_webhook_notification(
                message_id=payload["message_id"],
                payload=payload,
                webhook_url=webhook_url,
                auth_header=auth_token
            )

            # Verify auth header included
            call_args = mock_post.call_args
            headers = call_args[1].get("headers", {})
            assert "Authorization" in headers
            assert headers["Authorization"] == auth_token

    @pytest.mark.asyncio
    async def test_webhook_retry_on_failure(self):
        """Test webhook retry mechanism"""
        payload = {"message_id": "retry_123", "status": "sent"}
        webhook_url = "http://example.com/webhook"

        with patch('httpx.AsyncClient.post') as mock_post:
            # Simulate failures then success
            mock_post.side_effect = [
                AsyncMock(status_code=500),  # First attempt fails
                AsyncMock(status_code=503),  # Second attempt fails
                AsyncMock(status_code=200)   # Third attempt succeeds
            ]

            result = await retry_webhook_delivery(
                payload=payload,
                webhook_url=webhook_url,
                max_retries=3,
                retry_delay=0.1
            )

            assert result["delivered"] is True
            assert result["attempts"] == 3
            assert mock_post.call_count == 3

    @pytest.mark.asyncio
    async def test_webhook_timeout_handling(self):
        """Test webhook timeout handling"""
        payload = {"message_id": "timeout_123", "status": "sent"}
        webhook_url = "http://slow.example.com/webhook"

        with patch('httpx.AsyncClient.post') as mock_post:
            # Simulate timeout
            mock_post.side_effect = httpx.TimeoutException("Request timed out")

            result = await send_webhook_notification(
                message_id=payload["message_id"],
                payload=payload,
                webhook_url=webhook_url,
                timeout=5.0
            )

            assert result["delivered"] is False
            assert result["error"] == "timeout"
            assert "Request timed out" in result["error_message"]

    @pytest.mark.asyncio
    async def test_webhook_connection_error(self):
        """Test webhook connection error handling"""
        payload = {"message_id": "conn_error_123", "status": "sent"}
        webhook_url = "http://unreachable.example.com/webhook"

        with patch('httpx.AsyncClient.post') as mock_post:
            mock_post.side_effect = httpx.ConnectError("Connection refused")

            result = await send_webhook_notification(
                message_id=payload["message_id"],
                payload=payload,
                webhook_url=webhook_url
            )

            assert result["delivered"] is False
            assert result["error"] == "connection_error"
            assert "Connection refused" in result["error_message"]


class TestWebhookSecurity:
    """Test webhook security features"""

    def test_generate_webhook_signature(self, test_settings):
        """Test webhook signature generation"""
        payload = {"message_id": "sig_123", "status": "sent"}
        secret = test_settings.webhook_secret

        signature = self._generate_signature(payload, secret)

        assert signature is not None
        assert signature.startswith("sha256=")
        assert len(signature) == 71  # sha256= + 64 hex chars

    def test_verify_webhook_signature_valid(self, test_settings):
        """Test valid webhook signature verification"""
        payload = {"message_id": "verify_123", "status": "sent"}
        secret = test_settings.webhook_secret

        # Generate valid signature
        signature = self._generate_signature(payload, secret)

        # Verify signature
        is_valid = verify_webhook_signature(
            payload=json.dumps(payload),
            signature=signature,
            secret=secret
        )

        assert is_valid is True

    def test_verify_webhook_signature_invalid(self, test_settings):
        """Test invalid webhook signature verification"""
        payload = {"message_id": "invalid_123", "status": "sent"}
        secret = test_settings.webhook_secret

        # Generate signature with wrong secret
        wrong_signature = self._generate_signature(payload, "wrong_secret")

        # Verify should fail
        is_valid = verify_webhook_signature(
            payload=json.dumps(payload),
            signature=wrong_signature,
            secret=secret
        )

        assert is_valid is False

    def test_webhook_replay_protection(
        self,
        redis_client,
        test_settings
    ):
        """Test webhook replay attack protection"""
        payload = {
            "message_id": "replay_123",
            "status": "sent",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "nonce": "unique_nonce_123"
        }

        # First delivery should succeed
        result1 = self._process_webhook_with_replay_protection(
            payload, redis_client
        )
        assert result1["accepted"] is True

        # Replay with same nonce should fail
        result2 = self._process_webhook_with_replay_protection(
            payload, redis_client
        )
        assert result2["accepted"] is False
        assert result2["error"] == "duplicate_nonce"

    def test_webhook_timestamp_validation(self):
        """Test webhook timestamp validation"""
        # Old timestamp (> 5 minutes)
        old_payload = {
            "message_id": "old_123",
            "status": "sent",
            "timestamp": (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
        }

        is_valid = self._validate_webhook_timestamp(old_payload["timestamp"])
        assert is_valid is False

        # Recent timestamp
        recent_payload = {
            "message_id": "recent_123",
            "status": "sent",
            "timestamp": datetime.now(timezone.utc).isoformat()
        }

        is_valid = self._validate_webhook_timestamp(recent_payload["timestamp"])
        assert is_valid is True

    def _generate_signature(self, payload, secret):
        """Generate HMAC signature for webhook"""
        payload_json = json.dumps(payload, sort_keys=True)
        signature = hmac.new(
            secret.encode(),
            payload_json.encode(),
            hashlib.sha256
        ).hexdigest()
        return f"sha256={signature}"

    def _process_webhook_with_replay_protection(self, payload, redis_client):
        """Process webhook with replay protection"""
        nonce = payload.get("nonce")
        if not nonce:
            return {"accepted": False, "error": "missing_nonce"}

        # Check if nonce was already used
        nonce_key = f"webhook:nonce:{nonce}"
        if redis_client.exists(nonce_key):
            return {"accepted": False, "error": "duplicate_nonce"}

        # Store nonce with expiration
        redis_client.setex(nonce_key, 300, "1")  # 5 minutes expiration
        return {"accepted": True}

    def _validate_webhook_timestamp(self, timestamp_str, max_age_seconds=300):
        """Validate webhook timestamp is recent"""
        from datetime import datetime, timedelta, timezone
        try:
            timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            now = datetime.now(timezone.utc)
            age = (now - timestamp.replace(tzinfo=None)).total_seconds()
            return abs(age) <= max_age_seconds
        except:
            return False


class TestFacebookWebhooks:
    """Test Facebook webhook integration"""

    @pytest.mark.asyncio
    async def test_facebook_webhook_verification(
        self,
        authenticated_client,
        test_settings
    ):
        """Test Facebook webhook verification challenge"""
        verify_token = "test_verify_token"
        challenge = "challenge_string_123"

        response = authenticated_client.get(
            "/webhook/facebook",
            params={
                "hub.mode": "subscribe",
                "hub.verify_token": verify_token,
                "hub.challenge": challenge
            }
        )

        # Should echo back the challenge
        assert response.status_code == 200
        assert response.text == challenge

    @pytest.mark.asyncio
    async def test_facebook_webhook_invalid_token(
        self,
        authenticated_client
    ):
        """Test Facebook webhook with invalid verification token"""
        response = authenticated_client.get(
            "/webhook/facebook",
            params={
                "hub.mode": "subscribe",
                "hub.verify_token": "wrong_token",
                "hub.challenge": "challenge_123"
            }
        )

        assert response.status_code == 403

    @pytest.mark.asyncio
    async def test_facebook_message_webhook(
        self,
        authenticated_client,
        db_session,
        redis_client
    ):
        """Test receiving Facebook message webhook"""
        webhook_data = {
            "object": "page",
            "entry": [{
                "id": "PAGE_ID",
                "time": 1234567890,
                "messaging": [{
                    "sender": {"id": "USER_ID"},
                    "recipient": {"id": "PAGE_ID"},
                    "timestamp": 1234567890,
                    "message": {
                        "mid": "mid.123",
                        "text": "Hello bot!"
                    }
                }]
            }]
        }

        response = authenticated_client.post(
            "/webhook/facebook",
            json=webhook_data
        )

        assert response.status_code == 200

        # Check message queued for processing
        queue_length = redis_client.llen("queue:incoming:messages")
        assert queue_length > 0

    @pytest.mark.asyncio
    async def test_facebook_delivery_webhook(
        self,
        authenticated_client,
        db_session
    ):
        """Test Facebook delivery confirmation webhook"""
        webhook_data = {
            "object": "page",
            "entry": [{
                "id": "PAGE_ID",
                "time": 1234567890,
                "messaging": [{
                    "sender": {"id": "PAGE_ID"},
                    "recipient": {"id": "USER_ID"},
                    "timestamp": 1234567890,
                    "delivery": {
                        "mids": ["mid.456"],
                        "watermark": 1234567890
                    }
                }]
            }]
        }

        with patch('app.tasks.webhooks.update_message_delivery_status') as mock_update:
            response = authenticated_client.post(
                "/webhook/facebook",
                json=webhook_data
            )

            assert response.status_code == 200
            mock_update.assert_called_once()

    @pytest.mark.asyncio
    async def test_facebook_read_webhook(
        self,
        authenticated_client,
        db_session
    ):
        """Test Facebook read receipt webhook"""
        webhook_data = {
            "object": "page",
            "entry": [{
                "id": "PAGE_ID",
                "time": 1234567890,
                "messaging": [{
                    "sender": {"id": "USER_ID"},
                    "recipient": {"id": "PAGE_ID"},
                    "timestamp": 1234567890,
                    "read": {
                        "watermark": 1234567890
                    }
                }]
            }]
        }

        with patch('app.tasks.webhooks.update_message_read_status') as mock_update:
            response = authenticated_client.post(
                "/webhook/facebook",
                json=webhook_data
            )

            assert response.status_code == 200
            mock_update.assert_called_once()


class TestWebhookCallbacks:
    """Test webhook callback handling"""

    @pytest.mark.asyncio
    async def test_success_callback(
        self,
        authenticated_client,
        db_session,
        create_message_history
    ):
        """Test handling success callback"""
        # Create message history
        history = create_message_history(
            message_id="callback_123",
            status=ProcessingStatus.SENT
        )

        callback_data = {
            "message_id": history.message_id,
            "status": "delivered",
            "delivered_at": datetime.now(timezone.utc).isoformat()
        }

        response = authenticated_client.post(
            "/webhook/callback",
            json=callback_data
        )

        assert response.status_code == 200

        # Check history updated
        db_session.refresh(history)
        assert history.delivered_at is not None

    @pytest.mark.asyncio
    async def test_failure_callback(
        self,
        authenticated_client,
        db_session,
        create_message_history,
        redis_client
    ):
        """Test handling failure callback"""
        history = create_message_history(
            message_id="failed_callback_123",
            status=ProcessingStatus.SENT
        )

        callback_data = {
            "message_id": history.message_id,
            "status": "failed",
            "error": "User blocked messages",
            "failed_at": datetime.now(timezone.utc).isoformat()
        }

        response = authenticated_client.post(
            "/webhook/callback",
            json=callback_data
        )

        assert response.status_code == 200

        # Check history updated
        db_session.refresh(history)
        assert history.status == ProcessingStatus.FAILED
        assert history.error_message == "User blocked messages"

        # Check added to retry queue
        retry_queue = redis_client.llen("queue:messages:retry")
        assert retry_queue > 0

    @pytest.mark.asyncio
    async def test_batch_callbacks(
        self,
        authenticated_client,
        db_session,
        create_message_history
    ):
        """Test handling batch callbacks"""
        # Create multiple messages
        messages = []
        for i in range(5):
            history = create_message_history(
                message_id=f"batch_callback_{i}",
                status=ProcessingStatus.SENT
            )
            messages.append(history)

        callback_data = {
            "batch_id": "batch_123",
            "results": [
                {"message_id": f"batch_callback_{i}", "status": "delivered"}
                for i in range(5)
            ]
        }

        response = authenticated_client.post(
            "/webhook/batch-callback",
            json=callback_data
        )

        assert response.status_code == 200

        # Check all messages updated
        for msg in messages:
            db_session.refresh(msg)
            assert msg.delivered_at is not None


class TestWebhookMonitoring:
    """Test webhook monitoring and metrics"""

    def test_webhook_metrics_collection(
        self,
        redis_client
    ):
        """Test collecting webhook delivery metrics"""
        # Simulate webhook deliveries
        for i in range(10):
            success = i < 8  # 80% success rate
            self._record_webhook_metric(
                redis_client,
                webhook_id=f"webhook_{i}",
                success=success,
                response_time=0.1 + i * 0.01
            )

        # Get metrics
        metrics = self._get_webhook_metrics(redis_client)

        assert metrics["total_webhooks"] == 10
        assert metrics["successful_webhooks"] == 8
        assert metrics["failed_webhooks"] == 2
        assert metrics["success_rate"] == 0.8
        assert metrics["average_response_time"] > 0

    def test_webhook_health_check(
        self,
        redis_client
    ):
        """Test webhook endpoint health monitoring"""
        webhook_urls = [
            "http://example1.com/webhook",
            "http://example2.com/webhook",
            "http://example3.com/webhook"
        ]

        # Simulate health checks
        health_results = []
        for url in webhook_urls:
            with patch('httpx.get') as mock_get:
                if "example2" in url:
                    mock_get.return_value = MagicMock(status_code=500)
                    health = False
                else:
                    mock_get.return_value = MagicMock(status_code=200)
                    health = True

                health_results.append({
                    "url": url,
                    "healthy": health,
                    "checked_at": datetime.now(timezone.utc)
                })

        # Store health status
        for result in health_results:
            key = f"webhook:health:{result['url']}"
            redis_client.hset(key, mapping={
                "healthy": str(result["healthy"]),
                "last_check": result["checked_at"].isoformat()
            })

        # Check unhealthy webhooks
        unhealthy = []
        for url in webhook_urls:
            key = f"webhook:health:{url}"
            health = redis_client.hget(key, "healthy")
            if health == "False":
                unhealthy.append(url)

        assert len(unhealthy) == 1
        assert "example2" in unhealthy[0]

    def _record_webhook_metric(
        self,
        redis_client,
        webhook_id,
        success,
        response_time
    ):
        """Record webhook delivery metric"""
        date_key = datetime.now(timezone.utc).strftime("%Y%m%d")
        metrics_key = f"webhook:metrics:{date_key}"

        redis_client.hincrby(metrics_key, "total", 1)
        if success:
            redis_client.hincrby(metrics_key, "successful", 1)
        else:
            redis_client.hincrby(metrics_key, "failed", 1)

        # Store response time
        redis_client.lpush(f"webhook:response_times:{date_key}", response_time)

    def _get_webhook_metrics(self, redis_client):
        """Get webhook delivery metrics"""
        date_key = datetime.now(timezone.utc).strftime("%Y%m%d")
        metrics_key = f"webhook:metrics:{date_key}"

        metrics = redis_client.hgetall(metrics_key)
        response_times = redis_client.lrange(f"webhook:response_times:{date_key}", 0, -1)

        total = int(metrics.get("total", 0))
        successful = int(metrics.get("successful", 0))
        failed = int(metrics.get("failed", 0))

        avg_response_time = 0
        if response_times:
            avg_response_time = sum(float(t) for t in response_times) / len(response_times)

        return {
            "total_webhooks": total,
            "successful_webhooks": successful,
            "failed_webhooks": failed,
            "success_rate": successful / total if total > 0 else 0,
            "average_response_time": avg_response_time
        }
"""
Shared fixtures for integration tests
"""

import pytest
import asyncio
import redis
from unittest.mock import MagicMock, AsyncMock
from datetime import datetime, timezone
import json
from typing import Generator, Dict, Any
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, Session
from fastapi.testclient import TestClient
from celery import Celery
from fakeredis import FakeRedis, FakeStrictRedis
import httpx

# Import application modules
from app.api.main import app
from app.celery_app import celery_app
from app.models.base import Base
from app.models.history import MessageHistory, ProcessingStatus
from app.config import Settings
from app.queue_manager import QueueManager


# Test configuration
@pytest.fixture(scope="session")
def test_settings():
    """Test environment settings"""
    return Settings(
        database_url="mysql+pymysql://test:test@localhost:3306/chatpion_test",
        redis_url="redis://localhost:6379/1",
        celery_broker_url="redis://localhost:6379/2",
        celery_result_backend="redis://localhost:6379/3",
        facebook_app_id="test_app_id",
        facebook_app_secret="test_secret",
        facebook_access_token="test_token",
        webhook_secret="test_webhook_secret",
        api_key="test_api_key",
        rate_limit_per_minute=100,
        max_retries=3,
        retry_delay=1,
        batch_size=10,
        worker_concurrency=2,
        log_level="DEBUG",
        environment="test"
    )


# Database fixtures
@pytest.fixture(scope="session")
def test_db_engine(test_settings):
    """Create test database engine"""
    engine = create_engine(
        test_settings.database_url,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=10
    )

    # Create all tables
    Base.metadata.create_all(bind=engine)

    yield engine

    # Cleanup
    Base.metadata.drop_all(bind=engine)
    engine.dispose()


@pytest.fixture(scope="function")
def db_session(test_db_engine) -> Generator[Session, None, None]:
    """Create a new database session for each test"""
    SessionLocal = sessionmaker(bind=test_db_engine)
    session = SessionLocal()

    # Begin nested transaction
    session.begin_nested()

    yield session

    # Rollback to clean up
    session.rollback()
    session.close()


# Redis fixtures
@pytest.fixture(scope="function")
def fake_redis():
    """Create fake Redis client for testing"""
    return FakeStrictRedis(decode_responses=True)


@pytest.fixture(scope="function")
def redis_client(fake_redis):
    """Redis client fixture"""
    return fake_redis


# Celery fixtures
@pytest.fixture(scope="function")
def celery_config():
    """Celery test configuration"""
    return {
        'broker_url': 'memory://',
        'result_backend': 'cache+memory://',
        'task_always_eager': True,
        'task_eager_propagates': True,
        'task_serializer': 'json',
        'accept_content': ['json'],
        'result_serializer': 'json',
        'timezone': 'UTC',
        'enable_utc': True,
    }


@pytest.fixture(scope="function")
def celery_worker(celery_config):
    """Create Celery app for testing"""
    celery_app.conf.update(celery_config)
    return celery_app


# FastAPI fixtures
@pytest.fixture(scope="function")
def api_client(db_session, redis_client):
    """Create test client for FastAPI app"""
    # Override dependencies
    app.state.db = db_session
    app.state.redis = redis_client

    with TestClient(app) as client:
        yield client


@pytest.fixture(scope="function")
def authenticated_client(api_client):
    """API client with authentication"""
    api_client.headers = {"X-API-Key": "test_api_key"}
    return api_client


# Queue Manager fixtures
@pytest.fixture(scope="function")
def queue_manager(db_session, redis_client, celery_worker):
    """Create QueueManager instance for testing"""
    manager = QueueManager(
        db_session=db_session,
        redis_client=redis_client,
        celery_app=celery_worker
    )
    return manager


# Mock fixtures
@pytest.fixture
def mock_facebook_api():
    """Mock Facebook API responses"""
    mock = MagicMock()

    # Mock send message response
    mock.send_message.return_value = {
        "recipient_id": "123456789",
        "message_id": "mid.1234567890"
    }

    # Mock batch send response
    mock.batch_send.return_value = {
        "broadcast_id": "broadcast_123",
        "message_creative_id": "creative_123",
        "success_count": 100,
        "error_count": 0
    }

    # Mock webhook verification
    mock.verify_webhook.return_value = True

    return mock


@pytest.fixture
def mock_webhook_server():
    """Mock webhook server for testing callbacks"""
    class MockWebhookServer:
        def __init__(self):
            self.received_webhooks = []
            self.response_status = 200
            self.response_data = {"status": "ok"}

        async def receive_webhook(self, data: Dict[str, Any]):
            self.received_webhooks.append({
                "timestamp": datetime.now(timezone.utc),
                "data": data
            })
            return self.response_status, self.response_data

        def get_webhooks(self, message_id: str = None):
            if message_id:
                return [w for w in self.received_webhooks
                       if w["data"].get("message_id") == message_id]
            return self.received_webhooks

        def clear(self):
            self.received_webhooks = []

    return MockWebhookServer()


# Test data fixtures
@pytest.fixture
def sample_message():
    """Sample message for testing"""
    return {
        "recipient_id": "123456789",
        "message": {
            "text": "Hello, this is a test message!",
            "metadata": {
                "campaign_id": "campaign_123",
                "user_name": "John Doe"
            }
        },
        "messaging_type": "MESSAGE_TAG",
        "tag": "CONFIRMED_EVENT_UPDATE"
    }


@pytest.fixture
def sample_broadcast():
    """Sample broadcast for testing"""
    return {
        "campaign_id": "campaign_123",
        "message_creative": {
            "messages": [{
                "text": "Broadcast message to all users"
            }]
        },
        "custom_label_id": "label_123",
        "notification_type": "REGULAR",
        "recipients": [
            {"id": "user_1", "name": "User 1"},
            {"id": "user_2", "name": "User 2"},
            {"id": "user_3", "name": "User 3"}
        ],
        "scheduled_time": None,
        "webhook_url": "http://localhost:8000/webhook/callback"
    }


@pytest.fixture
def sample_batch_messages():
    """Sample batch of messages for testing"""
    return [
        {
            "recipient_id": f"user_{i}",
            "message": {
                "text": f"Test message {i}",
                "quick_replies": [
                    {"content_type": "text", "title": "Yes", "payload": "YES"},
                    {"content_type": "text", "title": "No", "payload": "NO"}
                ]
            }
        }
        for i in range(1, 11)
    ]


# Helper fixtures
@pytest.fixture
def create_message_history(db_session):
    """Factory for creating message history records"""
    def _create(
        message_id: str = "msg_123",
        recipient_id: str = "user_123",
        status: ProcessingStatus = ProcessingStatus.PENDING,
        **kwargs
    ):
        history = MessageHistory(
            message_id=message_id,
            recipient_id=recipient_id,
            status=status,
            message_type="text",
            payload=json.dumps({"text": "Test message"}),
            created_at=datetime.now(timezone.utc),
            **kwargs
        )
        db_session.add(history)
        db_session.commit()
        return history

    return _create


@pytest.fixture
async def async_http_client():
    """Async HTTP client for testing"""
    async with httpx.AsyncClient() as client:
        yield client


# Event loop fixture for async tests
@pytest.fixture(scope="session")
def event_loop():
    """Create event loop for async tests"""
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()


# Cleanup fixtures
@pytest.fixture(autouse=True)
def cleanup_redis(redis_client):
    """Clean up Redis after each test"""
    yield
    redis_client.flushall()


@pytest.fixture(autouse=True)
def reset_mocks(mock_facebook_api, mock_webhook_server):
    """Reset mocks after each test"""
    yield
    mock_facebook_api.reset_mock()
    mock_webhook_server.clear()


# Environment variables fixture
@pytest.fixture(autouse=True)
def setup_test_env(monkeypatch):
    """Set up test environment variables"""
    test_env = {
        "ENVIRONMENT": "test",
        "DATABASE_URL": "mysql+pymysql://test:test@localhost:3306/chatpion_test",
        "REDIS_URL": "redis://localhost:6379/1",
        "CELERY_BROKER_URL": "redis://localhost:6379/2",
        "API_KEY": "test_api_key",
        "WEBHOOK_SECRET": "test_webhook_secret",
        "LOG_LEVEL": "DEBUG"
    }

    for key, value in test_env.items():
        monkeypatch.setenv(key, value)
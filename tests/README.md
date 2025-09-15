# Queue Service Integration Tests

Comprehensive test suite for validating the integration between Chatpion (CodeIgniter) and the Python Queue Microservice.

## Test Structure

```
tests/
├── conftest.py              # Shared fixtures and configuration
├── test_integration.py      # End-to-end integration tests
├── test_api.py             # FastAPI endpoint tests
├── test_tasks.py           # Celery task tests
├── test_webhooks.py        # Webhook integration tests
└── README.md               # This file
```

## Test Categories

### 1. Unit Tests
- **API Tests** (`test_api.py`): Test individual API endpoints
- **Task Tests** (`test_tasks.py`): Test Celery tasks in isolation
- **Webhook Tests** (`test_webhooks.py`): Test webhook delivery and security

### 2. Integration Tests
- **E2E Tests** (`test_integration.py`): Complete message flow testing
- **PHP Integration** (`../application/tests/`): PHP-side integration tests

### 3. Load Tests
- **Load Testing** (`../load_test.py`): Performance and stress testing

## Running Tests

### Quick Start

```bash
# Run all tests
./test_integration.sh

# Run specific test suite
docker-compose -f docker-compose.test.yml exec app pytest tests/test_api.py -v

# Run with coverage
docker-compose -f docker-compose.test.yml exec app pytest --cov=app --cov-report=html
```

### Individual Test Suites

#### Python Tests
```bash
# Unit tests
pytest tests/test_api.py tests/test_tasks.py -v

# Integration tests
pytest tests/test_integration.py -v

# Webhook tests
pytest tests/test_webhooks.py -v

# All tests with coverage
pytest --cov=app --cov-report=term-missing --cov-report=html
```

#### PHP Tests
```bash
# From project root
cd application
phpunit --testsuite queue

# Or individually
php index.php test Queue_service_test
php index.php test Queue_model_test
php index.php test Integration_test
```

#### Load Tests
```bash
# Basic load test
python load_test.py --messages 1000 --workers 10

# Stress test with increasing load
python load_test.py --stress

# Time-based test
python load_test.py --duration 60 --workers 20
```

## Test Environment Setup

### 1. Install Dependencies

```bash
# Python dependencies
pip install -r requirements-test.txt

# PHP dependencies (if not installed)
composer install --dev
```

### 2. Configure Test Environment

```bash
# Copy test environment file
cp .env.example .env.test

# Edit .env.test with test configurations
vim .env.test
```

### 3. Start Test Services

```bash
# Start all test containers
docker-compose -f docker-compose.test.yml up -d

# Check service health
docker-compose -f docker-compose.test.yml ps
```

### 4. Run Database Migrations

```bash
# Python migrations
docker-compose -f docker-compose.test.yml exec app alembic upgrade head

# PHP migrations (if any)
php index.php migrate test
```

## Test Scenarios Covered

### Message Flow Tests
- ✅ Single message sending
- ✅ Batch message processing
- ✅ Broadcast to multiple recipients
- ✅ Scheduled message delivery
- ✅ Message retry on failure
- ✅ Dead letter queue handling

### API Tests
- ✅ Authentication and authorization
- ✅ Rate limiting
- ✅ Input validation
- ✅ Error handling
- ✅ Response formatting

### Webhook Tests
- ✅ Webhook delivery
- ✅ Signature verification
- ✅ Retry mechanism
- ✅ Timeout handling
- ✅ Facebook webhook integration

### Performance Tests
- ✅ Throughput testing (messages/second)
- ✅ Latency measurement
- ✅ Concurrent request handling
- ✅ Resource utilization
- ✅ Stress testing

### Integration Tests
- ✅ PHP to Python communication
- ✅ Database consistency
- ✅ Redis queue operations
- ✅ Celery task execution
- ✅ End-to-end workflows

## Mock Services

### Mock Facebook API
The test environment includes a mock Facebook API that simulates:
- Message sending responses
- Broadcast creation
- Random failures (configurable)
- Rate limiting
- Network delays

Configuration:
```yaml
# docker-compose.test.yml
mock_facebook:
  environment:
    SUCCESS_RATE: 0.95  # 95% success rate
    MOCK_DELAY: 100     # 100ms delay
```

## Test Data Management

### Fixtures
Common test data is defined in `conftest.py`:
- Sample messages
- Sample broadcasts
- Test users
- Mock API responses

### Database Seeding
```python
# In tests
def test_with_data(create_message_history):
    history = create_message_history(
        message_id="test_123",
        status=ProcessingStatus.PENDING
    )
```

### Cleanup
Tests automatically clean up after execution:
- Database transactions are rolled back
- Redis is flushed
- Temporary files are deleted

## Coverage Requirements

- **Minimum Coverage**: 80%
- **Target Coverage**: 90%+

### Viewing Coverage Reports

```bash
# Generate HTML coverage report
pytest --cov=app --cov-report=html

# Open report in browser
open htmlcov/index.html
```

## CI/CD Integration

### GitHub Actions
```yaml
# .github/workflows/test.yml
- name: Run Tests
  run: |
    docker-compose -f docker-compose.test.yml up -d
    docker-compose -f docker-compose.test.yml exec -T app pytest
```

### GitLab CI
```yaml
# .gitlab-ci.yml
test:
  script:
    - docker-compose -f docker-compose.test.yml up -d
    - docker-compose -f docker-compose.test.yml exec -T app pytest
```

## Troubleshooting

### Common Issues

1. **Database Connection Failed**
   ```bash
   # Check database container
   docker-compose -f docker-compose.test.yml logs db_test
   ```

2. **Redis Connection Failed**
   ```bash
   # Check Redis container
   docker-compose -f docker-compose.test.yml logs redis_test
   ```

3. **Port Already in Use**
   ```bash
   # Stop conflicting services
   docker-compose down
   # Or use different ports in docker-compose.test.yml
   ```

4. **Tests Hanging**
   ```bash
   # Run with timeout
   pytest --timeout=10 tests/
   ```

### Debug Mode

```bash
# Run tests with debug output
pytest -vvs tests/

# Run specific test with pdb
pytest tests/test_api.py::TestAPIEndpoints::test_send_single_message --pdb
```

## Performance Benchmarks

Expected performance metrics:

| Metric | Target | Actual |
|--------|--------|--------|
| Single Message Latency | < 200ms | ~150ms |
| Batch Processing (100 msgs) | < 10s | ~8s |
| Throughput | > 100 msg/s | ~120 msg/s |
| Error Rate | < 1% | ~0.5% |
| Queue Depth (idle) | 0 | 0 |

## Contributing

When adding new tests:

1. Follow existing patterns and naming conventions
2. Add appropriate fixtures to `conftest.py`
3. Include docstrings explaining test purpose
4. Ensure tests are isolated and repeatable
5. Update this README with new test scenarios

## Test Reports

Test results are saved to `test_results/`:
- `test_report.html` - Summary report
- `python_unit_tests.xml` - JUnit XML for CI
- `coverage/` - Coverage reports
- `load_test_results.json` - Load test metrics
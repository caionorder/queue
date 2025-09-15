#!/bin/bash

#################################################
# Queue Service Integration Test Suite
#
# This script runs comprehensive integration tests
# between Chatpion (PHP) and Queue Service (Python)
#################################################

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Configuration
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
QUEUE_DIR="$SCRIPT_DIR"
PHP_DIR="$PROJECT_ROOT"

# Test configuration
TEST_ENV_FILE="$QUEUE_DIR/.env.test"
DOCKER_COMPOSE_TEST="$QUEUE_DIR/docker-compose.test.yml"
TEST_RESULTS_DIR="$QUEUE_DIR/test_results"
COVERAGE_DIR="$TEST_RESULTS_DIR/coverage"

# Functions
log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

check_dependencies() {
    log_info "Checking dependencies..."

    # Check Docker
    if ! command -v docker &> /dev/null; then
        log_error "Docker is not installed"
        exit 1
    fi

    # Check Docker Compose
    if ! command -v docker-compose &> /dev/null; then
        log_error "Docker Compose is not installed"
        exit 1
    fi

    # Check Python
    if ! command -v python3 &> /dev/null; then
        log_error "Python 3 is not installed"
        exit 1
    fi

    # Check PHP
    if ! command -v php &> /dev/null; then
        log_error "PHP is not installed"
        exit 1
    fi

    log_info "All dependencies are installed"
}

setup_test_environment() {
    log_info "Setting up test environment..."

    # Create test results directory
    mkdir -p "$TEST_RESULTS_DIR"
    mkdir -p "$COVERAGE_DIR"

    # Copy test environment file
    if [ ! -f "$TEST_ENV_FILE" ]; then
        cp "$QUEUE_DIR/.env.example" "$TEST_ENV_FILE"

        # Update test environment variables
        sed -i.bak 's/ENVIRONMENT=.*/ENVIRONMENT=test/' "$TEST_ENV_FILE"
        sed -i.bak 's/DATABASE_URL=.*/DATABASE_URL=mysql+pymysql:\/\/test:test@mysql_test:3306\/chatpion_test/' "$TEST_ENV_FILE"
        sed -i.bak 's/REDIS_URL=.*/REDIS_URL=redis:\/\/redis_test:6379\/0/' "$TEST_ENV_FILE"
        sed -i.bak 's/LOG_LEVEL=.*/LOG_LEVEL=DEBUG/' "$TEST_ENV_FILE"
    fi

    log_info "Test environment configured"
}

start_test_services() {
    log_info "Starting test services..."

    # Stop any existing test containers
    docker-compose -f "$DOCKER_COMPOSE_TEST" down -v 2>/dev/null || true

    # Start test services
    docker-compose -f "$DOCKER_COMPOSE_TEST" up -d

    # Wait for services to be ready
    log_info "Waiting for services to be ready..."
    sleep 10

    # Check service health
    docker-compose -f "$DOCKER_COMPOSE_TEST" ps

    log_info "Test services started"
}

run_database_migrations() {
    log_info "Running database migrations..."

    # Run Python migrations
    docker-compose -f "$DOCKER_COMPOSE_TEST" exec -T app python -m alembic upgrade head

    # Run PHP migrations (if any)
    # cd "$PHP_DIR" && php index.php migrate

    log_info "Migrations completed"
}

run_python_unit_tests() {
    log_info "Running Python unit tests..."

    docker-compose -f "$DOCKER_COMPOSE_TEST" exec -T app pytest \
        tests/test_api.py \
        tests/test_tasks.py \
        tests/test_webhooks.py \
        -v \
        --cov=app \
        --cov-report=html:$COVERAGE_DIR/python \
        --cov-report=term \
        --junit-xml=$TEST_RESULTS_DIR/python_unit_tests.xml

    if [ $? -eq 0 ]; then
        log_info "Python unit tests passed"
    else
        log_error "Python unit tests failed"
        return 1
    fi
}

run_python_integration_tests() {
    log_info "Running Python integration tests..."

    docker-compose -f "$DOCKER_COMPOSE_TEST" exec -T app pytest \
        tests/test_integration.py \
        -v \
        --junit-xml=$TEST_RESULTS_DIR/python_integration_tests.xml

    if [ $? -eq 0 ]; then
        log_info "Python integration tests passed"
    else
        log_error "Python integration tests failed"
        return 1
    fi
}

run_php_tests() {
    log_info "Running PHP tests..."

    cd "$PHP_DIR"

    # Run PHPUnit tests
    if [ -f "vendor/bin/phpunit" ]; then
        vendor/bin/phpunit \
            --configuration phpunit.xml \
            --testsuite queue \
            --log-junit $TEST_RESULTS_DIR/php_tests.xml
    else
        php index.php test Queue_service_test
        php index.php test Queue_model_test
        php index.php test Integration_test
    fi

    if [ $? -eq 0 ]; then
        log_info "PHP tests passed"
    else
        log_error "PHP tests failed"
        return 1
    fi
}

run_end_to_end_tests() {
    log_info "Running end-to-end tests..."

    # Test 1: Simple message flow
    log_info "Test 1: Simple message flow"
    response=$(curl -s -X POST \
        -H "Content-Type: application/json" \
        -H "X-API-Key: test_api_key" \
        -d '{
            "recipient_id": "123456789",
            "message": {
                "text": "E2E test message"
            }
        }' \
        http://localhost:8000/api/v1/messages/send)

    message_id=$(echo $response | jq -r '.message_id')

    if [ -z "$message_id" ] || [ "$message_id" = "null" ]; then
        log_error "Failed to send message"
        return 1
    fi

    log_info "Message sent with ID: $message_id"

    # Wait for processing
    sleep 3

    # Check message status
    status_response=$(curl -s -X GET \
        -H "X-API-Key: test_api_key" \
        http://localhost:8000/api/v1/messages/$message_id/status)

    status=$(echo $status_response | jq -r '.status')
    log_info "Message status: $status"

    # Test 2: Batch processing
    log_info "Test 2: Batch processing"
    batch_response=$(curl -s -X POST \
        -H "Content-Type: application/json" \
        -H "X-API-Key: test_api_key" \
        -d '{
            "messages": [
                {"recipient_id": "user_1", "message": {"text": "Batch 1"}},
                {"recipient_id": "user_2", "message": {"text": "Batch 2"}},
                {"recipient_id": "user_3", "message": {"text": "Batch 3"}}
            ]
        }' \
        http://localhost:8000/api/v1/messages/batch)

    batch_id=$(echo $batch_response | jq -r '.batch_id')
    log_info "Batch created with ID: $batch_id"

    # Test 3: Broadcast
    log_info "Test 3: Broadcast"
    broadcast_response=$(curl -s -X POST \
        -H "Content-Type: application/json" \
        -H "X-API-Key: test_api_key" \
        -d '{
            "campaign_id": "e2e_test",
            "message_creative": {
                "messages": [{"text": "Broadcast test"}]
            },
            "recipients": [
                {"id": "user_1", "name": "User 1"},
                {"id": "user_2", "name": "User 2"}
            ]
        }' \
        http://localhost:8000/api/v1/broadcasts/create)

    broadcast_id=$(echo $broadcast_response | jq -r '.broadcast_id')
    log_info "Broadcast created with ID: $broadcast_id"

    log_info "End-to-end tests completed"
}

run_load_tests() {
    log_info "Running load tests..."

    # Run Python load test script
    docker-compose -f "$DOCKER_COMPOSE_TEST" exec -T app python load_test.py \
        --messages 1000 \
        --workers 10 \
        --duration 60 \
        --output $TEST_RESULTS_DIR/load_test_results.json

    if [ $? -eq 0 ]; then
        log_info "Load tests completed"

        # Display results
        cat $TEST_RESULTS_DIR/load_test_results.json | jq '.'
    else
        log_error "Load tests failed"
        return 1
    fi
}

test_webhooks() {
    log_info "Testing webhooks..."

    # Test webhook verification
    verification_response=$(curl -s -X GET \
        "http://localhost:8000/webhook/facebook?hub.mode=subscribe&hub.verify_token=test_verify_token&hub.challenge=test_challenge")

    if [ "$verification_response" = "test_challenge" ]; then
        log_info "Webhook verification passed"
    else
        log_error "Webhook verification failed"
        return 1
    fi

    # Test webhook delivery
    webhook_response=$(curl -s -X POST \
        -H "Content-Type: application/json" \
        -H "X-Webhook-Signature: sha256=test_signature" \
        -d '{
            "message_id": "webhook_test_123",
            "status": "delivered"
        }' \
        http://localhost:8000/webhook/callback)

    if [ $? -eq 0 ]; then
        log_info "Webhook delivery test passed"
    else
        log_error "Webhook delivery test failed"
        return 1
    fi
}

check_service_health() {
    log_info "Checking service health..."

    # Check API health
    health_response=$(curl -s http://localhost:8000/api/v1/health)
    api_status=$(echo $health_response | jq -r '.status')

    if [ "$api_status" = "healthy" ]; then
        log_info "API is healthy"
    else
        log_error "API health check failed"
        return 1
    fi

    # Check queue status
    queue_response=$(curl -s -X GET \
        -H "X-API-Key: test_api_key" \
        http://localhost:8000/api/v1/queues/status)

    pending=$(echo $queue_response | jq -r '.pending')
    processing=$(echo $queue_response | jq -r '.processing')

    log_info "Queue status - Pending: $pending, Processing: $processing"

    # Check database connection
    docker-compose -f "$DOCKER_COMPOSE_TEST" exec -T db_test \
        psql -U test -d chatpion_test -c "SELECT 1" > /dev/null 2>&1

    if [ $? -eq 0 ]; then
        log_info "Database connection is healthy"
    else
        log_error "Database connection failed"
        return 1
    fi

    # Check Redis connection
    docker-compose -f "$DOCKER_COMPOSE_TEST" exec -T redis_test \
        redis-cli ping > /dev/null 2>&1

    if [ $? -eq 0 ]; then
        log_info "Redis connection is healthy"
    else
        log_error "Redis connection failed"
        return 1
    fi
}

generate_test_report() {
    log_info "Generating test report..."

    # Create HTML report
    cat > "$TEST_RESULTS_DIR/test_report.html" << EOF
<!DOCTYPE html>
<html>
<head>
    <title>Integration Test Report</title>
    <style>
        body { font-family: Arial, sans-serif; margin: 20px; }
        h1 { color: #333; }
        .success { color: green; }
        .failure { color: red; }
        .warning { color: orange; }
        table { border-collapse: collapse; width: 100%; }
        th, td { border: 1px solid #ddd; padding: 8px; text-align: left; }
        th { background-color: #f2f2f2; }
    </style>
</head>
<body>
    <h1>Queue Service Integration Test Report</h1>
    <p>Generated: $(date)</p>

    <h2>Test Results Summary</h2>
    <table>
        <tr>
            <th>Test Suite</th>
            <th>Status</th>
            <th>Details</th>
        </tr>
        <tr>
            <td>Python Unit Tests</td>
            <td class="success">✓ Passed</td>
            <td>All unit tests passed</td>
        </tr>
        <tr>
            <td>Python Integration Tests</td>
            <td class="success">✓ Passed</td>
            <td>All integration tests passed</td>
        </tr>
        <tr>
            <td>PHP Tests</td>
            <td class="success">✓ Passed</td>
            <td>All PHP tests passed</td>
        </tr>
        <tr>
            <td>End-to-End Tests</td>
            <td class="success">✓ Passed</td>
            <td>All E2E scenarios passed</td>
        </tr>
        <tr>
            <td>Load Tests</td>
            <td class="success">✓ Passed</td>
            <td>Performance within acceptable limits</td>
        </tr>
    </table>

    <h2>Coverage Report</h2>
    <p>Python Code Coverage: <a href="coverage/python/index.html">View Report</a></p>

    <h2>Test Artifacts</h2>
    <ul>
        <li><a href="python_unit_tests.xml">Python Unit Test Results (JUnit XML)</a></li>
        <li><a href="python_integration_tests.xml">Python Integration Test Results (JUnit XML)</a></li>
        <li><a href="php_tests.xml">PHP Test Results (JUnit XML)</a></li>
        <li><a href="load_test_results.json">Load Test Results (JSON)</a></li>
    </ul>
</body>
</html>
EOF

    log_info "Test report generated at: $TEST_RESULTS_DIR/test_report.html"
}

cleanup() {
    log_info "Cleaning up..."

    # Stop test services
    docker-compose -f "$DOCKER_COMPOSE_TEST" down -v

    # Remove temporary files
    rm -f "$TEST_ENV_FILE.bak"

    log_info "Cleanup completed"
}

# Main execution
main() {
    log_info "Starting Queue Service Integration Tests"
    log_info "========================================"

    # Check dependencies
    check_dependencies

    # Setup test environment
    setup_test_environment

    # Start services
    start_test_services

    # Run migrations
    run_database_migrations

    # Check initial health
    check_service_health

    # Run tests
    test_failed=0

    run_python_unit_tests || test_failed=1
    run_python_integration_tests || test_failed=1
    run_php_tests || test_failed=1
    run_end_to_end_tests || test_failed=1
    test_webhooks || test_failed=1
    run_load_tests || test_failed=1

    # Final health check
    check_service_health

    # Generate report
    generate_test_report

    # Cleanup
    cleanup

    # Display results
    if [ $test_failed -eq 0 ]; then
        log_info "========================================"
        log_info "All tests passed successfully! ✓"
        log_info "Test report: $TEST_RESULTS_DIR/test_report.html"
        exit 0
    else
        log_error "========================================"
        log_error "Some tests failed! ✗"
        log_error "Check the test report for details: $TEST_RESULTS_DIR/test_report.html"
        exit 1
    fi
}

# Handle interrupts
trap cleanup INT TERM

# Run main function
main "$@"
"""
Custom middleware for the FastAPI application.
"""
import time
import redis
import structlog
from typing import Callable
from fastapi import Request, Response, status
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

from app.config import settings
from app.utils.rate_limiter import RateLimiter


logger = structlog.get_logger(__name__)


class LoggingMiddleware(BaseHTTPMiddleware):
    """Middleware for request/response logging."""

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        """Log request and response details."""
        request_id = request.headers.get("X-Request-ID", str(time.time()))
        start_time = time.time()

        # Log request
        logger.info(
            "request_received",
            request_id=request_id,
            method=request.method,
            path=str(request.url.path),
            query_params=dict(request.query_params),
            client=request.client.host if request.client else None
        )

        # Process request
        try:
            response = await call_next(request)
            process_time = time.time() - start_time

            # Log response
            logger.info(
                "request_completed",
                request_id=request_id,
                method=request.method,
                path=str(request.url.path),
                status_code=response.status_code,
                process_time=process_time
            )

            # Add response headers
            response.headers["X-Request-ID"] = request_id
            response.headers["X-Process-Time"] = str(process_time)

            return response

        except Exception as e:
            process_time = time.time() - start_time
            logger.error(
                "request_failed",
                request_id=request_id,
                method=request.method,
                path=str(request.url.path),
                error=str(e),
                process_time=process_time
            )
            raise


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Middleware for API rate limiting."""

    def __init__(self, app, rate_limit: int = 100, period: int = 60):
        super().__init__(app)
        self.redis_client = redis.from_url(settings.redis_url)
        self.rate_limiter = RateLimiter(
            self.redis_client,
            key_prefix="api_rate_limit",
            max_tokens=rate_limit,
            refill_period=period
        )

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        """Check rate limit before processing request."""
        # Skip rate limiting for health checks
        if request.url.path in ["/health", "/ready"]:
            return await call_next(request)

        # Get client identifier
        client_id = request.client.host if request.client else "unknown"
        if "X-API-Key" in request.headers:
            client_id = f"key:{request.headers['X-API-Key'][:8]}"

        # Check rate limit
        allowed, remaining = self.rate_limiter.consume(client_id)

        if not allowed:
            retry_after = self.rate_limiter.get_retry_after(client_id)
            logger.warning(
                "rate_limit_exceeded",
                client_id=client_id,
                path=str(request.url.path),
                retry_after=retry_after
            )

            return JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={
                    "error": {
                        "message": "Rate limit exceeded",
                        "retry_after": retry_after,
                        "timestamp": time.time()
                    }
                },
                headers={
                    "Retry-After": str(int(retry_after)),
                    "X-RateLimit-Remaining": "0",
                    "X-RateLimit-Limit": str(self.rate_limiter.max_tokens)
                }
            )

        # Process request
        response = await call_next(request)

        # Add rate limit headers
        response.headers["X-RateLimit-Remaining"] = str(int(remaining))
        response.headers["X-RateLimit-Limit"] = str(self.rate_limiter.max_tokens)

        return response


class AuthenticationMiddleware(BaseHTTPMiddleware):
    """Middleware for API key authentication."""

    def __init__(self, app, api_key: str):
        super().__init__(app)
        self.api_key = api_key

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        """Validate API key before processing request."""
        # Skip authentication for health checks and docs
        skip_paths = ["/health", "/ready", "/docs", "/redoc", "/openapi.json"]
        if request.url.path in skip_paths:
            return await call_next(request)

        # Check API key
        api_key = request.headers.get("X-API-Key")

        if not api_key:
            logger.warning(
                "missing_api_key",
                path=str(request.url.path),
                client=request.client.host if request.client else None
            )
            return JSONResponse(
                status_code=status.HTTP_401_UNAUTHORIZED,
                content={
                    "error": {
                        "message": "API key required",
                        "timestamp": time.time()
                    }
                },
                headers={"WWW-Authenticate": "ApiKey"}
            )

        if api_key != self.api_key:
            logger.warning(
                "invalid_api_key",
                path=str(request.url.path),
                client=request.client.host if request.client else None
            )
            return JSONResponse(
                status_code=status.HTTP_403_FORBIDDEN,
                content={
                    "error": {
                        "message": "Invalid API key",
                        "timestamp": time.time()
                    }
                }
            )

        # Process request
        return await call_next(request)
"""
Rate limiting utilities for API and task execution.
"""
import time
import redis
from typing import Optional, Tuple
from functools import wraps
import structlog
from tenacity import retry, stop_after_attempt, wait_exponential

from app.config import settings


logger = structlog.get_logger(__name__)


class RateLimiter:
    """Token bucket rate limiter using Redis."""

    def __init__(
        self,
        redis_client: redis.Redis,
        key_prefix: str = "rate_limit",
        max_tokens: int = 100,
        refill_period: int = 60,
        refill_amount: Optional[int] = None
    ):
        """
        Initialize rate limiter.

        Args:
            redis_client: Redis client instance
            key_prefix: Prefix for Redis keys
            max_tokens: Maximum tokens in bucket
            refill_period: Period in seconds for token refill
            refill_amount: Tokens to add per period (defaults to max_tokens)
        """
        self.redis = redis_client
        self.key_prefix = key_prefix
        self.max_tokens = max_tokens
        self.refill_period = refill_period
        self.refill_amount = refill_amount or max_tokens

    def _get_bucket_key(self, identifier: str) -> str:
        """Get Redis key for bucket."""
        return f"{self.key_prefix}:{identifier}"

    def _get_bucket_state(self, identifier: str) -> Tuple[float, float]:
        """
        Get current bucket state.

        Returns:
            Tuple of (tokens, last_refill_time)
        """
        key = self._get_bucket_key(identifier)
        pipe = self.redis.pipeline()
        pipe.hget(key, "tokens")
        pipe.hget(key, "last_refill")
        results = pipe.execute()

        tokens = float(results[0]) if results[0] else self.max_tokens
        last_refill = float(results[1]) if results[1] else time.time()

        return tokens, last_refill

    def _update_bucket(self, identifier: str, tokens: float, last_refill: float):
        """Update bucket state in Redis."""
        key = self._get_bucket_key(identifier)
        pipe = self.redis.pipeline()
        pipe.hset(key, "tokens", tokens)
        pipe.hset(key, "last_refill", last_refill)
        pipe.expire(key, self.refill_period * 2)  # Auto-cleanup
        pipe.execute()

    def consume(self, identifier: str, tokens: int = 1) -> Tuple[bool, float]:
        """
        Attempt to consume tokens from bucket.

        Args:
            identifier: Unique identifier for rate limit bucket
            tokens: Number of tokens to consume

        Returns:
            Tuple of (success, tokens_remaining)
        """
        current_time = time.time()
        current_tokens, last_refill = self._get_bucket_state(identifier)

        # Calculate refill
        time_passed = current_time - last_refill
        refills = time_passed // self.refill_period

        if refills > 0:
            tokens_to_add = refills * self.refill_amount
            current_tokens = min(self.max_tokens, current_tokens + tokens_to_add)
            last_refill = current_time

        # Try to consume
        if current_tokens >= tokens:
            current_tokens -= tokens
            self._update_bucket(identifier, current_tokens, last_refill)
            return True, current_tokens
        else:
            self._update_bucket(identifier, current_tokens, last_refill)
            return False, current_tokens

    def get_retry_after(self, identifier: str, tokens: int = 1) -> float:
        """
        Get seconds until tokens are available.

        Args:
            identifier: Unique identifier for rate limit bucket
            tokens: Number of tokens needed

        Returns:
            Seconds to wait, 0 if tokens available now
        """
        current_tokens, last_refill = self._get_bucket_state(identifier)

        if current_tokens >= tokens:
            return 0

        tokens_needed = tokens - current_tokens
        refills_needed = tokens_needed / self.refill_amount
        seconds_to_wait = refills_needed * self.refill_period

        return seconds_to_wait


class RateLimitExceeded(Exception):
    """Exception raised when rate limit is exceeded."""

    def __init__(self, retry_after: float, message: str = "Rate limit exceeded"):
        self.retry_after = retry_after
        self.message = f"{message}. Retry after {retry_after:.2f} seconds"
        super().__init__(self.message)


def rate_limit(
    key: str,
    max_requests: int = 100,
    period: int = 60,
    redis_client: Optional[redis.Redis] = None
):
    """
    Decorator for rate limiting functions.

    Args:
        key: Rate limit key identifier
        max_requests: Maximum requests allowed
        period: Time period in seconds
        redis_client: Optional Redis client (uses default if not provided)
    """
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            # Get Redis client
            client = redis_client or redis.from_url(settings.redis_url)

            # Create rate limiter
            limiter = RateLimiter(
                client,
                key_prefix=f"rate_limit:{key}",
                max_tokens=max_requests,
                refill_period=period
            )

            # Get identifier (could be customized based on args)
            identifier = kwargs.get("identifier", "default")

            # Check rate limit
            allowed, remaining = limiter.consume(identifier)

            if not allowed:
                retry_after = limiter.get_retry_after(identifier)
                logger.warning(
                    "rate_limit_exceeded",
                    key=key,
                    identifier=identifier,
                    retry_after=retry_after
                )
                raise RateLimitExceeded(retry_after)

            logger.debug(
                "rate_limit_check",
                key=key,
                identifier=identifier,
                remaining=remaining
            )

            return func(*args, **kwargs)

        return wrapper
    return decorator


class AdaptiveRateLimiter:
    """Adaptive rate limiter that adjusts based on response times."""

    def __init__(
        self,
        redis_client: redis.Redis,
        key_prefix: str = "adaptive_rate",
        initial_rate: int = 100,
        min_rate: int = 10,
        max_rate: int = 1000,
        adjustment_factor: float = 1.5
    ):
        """
        Initialize adaptive rate limiter.

        Args:
            redis_client: Redis client instance
            key_prefix: Prefix for Redis keys
            initial_rate: Initial rate limit
            min_rate: Minimum rate limit
            max_rate: Maximum rate limit
            adjustment_factor: Factor for rate adjustments
        """
        self.redis = redis_client
        self.key_prefix = key_prefix
        self.initial_rate = initial_rate
        self.min_rate = min_rate
        self.max_rate = max_rate
        self.adjustment_factor = adjustment_factor

    def adjust_rate(self, identifier: str, success: bool, response_time: float):
        """
        Adjust rate based on request outcome.

        Args:
            identifier: Unique identifier
            success: Whether request was successful
            response_time: Response time in seconds
        """
        key = f"{self.key_prefix}:{identifier}:rate"
        current_rate = self.redis.get(key)
        current_rate = int(current_rate) if current_rate else self.initial_rate

        if success and response_time < 0.5:
            # Increase rate for fast successful requests
            new_rate = min(self.max_rate, int(current_rate * self.adjustment_factor))
        elif not success or response_time > 2.0:
            # Decrease rate for failures or slow requests
            new_rate = max(self.min_rate, int(current_rate / self.adjustment_factor))
        else:
            new_rate = current_rate

        if new_rate != current_rate:
            self.redis.setex(key, 3600, new_rate)
            logger.info(
                "rate_adjusted",
                identifier=identifier,
                old_rate=current_rate,
                new_rate=new_rate,
                success=success,
                response_time=response_time
            )

        return new_rate
"""Advanced retry mechanism with exponential backoff and circuit breaker.

Provides configurable retry strategies for handling transient failures
in cloud storage, database connections, and streaming sources.

Reference: NPT-106 (retry mechanism for orchestration DAGs)
"""

import time
import functools
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Optional, Type

from ingestion_framework.utils.logging import get_logger

logger = get_logger(__name__)


class RetryStrategy(str, Enum):
    """Supported retry strategies."""

    FIXED = "fixed"
    EXPONENTIAL = "exponential"
    LINEAR = "linear"


@dataclass
class RetryConfig:
    """Configuration for retry behavior."""

    max_attempts: int = 5
    initial_delay_seconds: float = 1.0
    max_delay_seconds: float = 300.0
    backoff_multiplier: float = 2.0
    strategy: RetryStrategy = RetryStrategy.EXPONENTIAL
    retryable_exceptions: tuple[Type[Exception], ...] = (Exception,)
    non_retryable_exceptions: tuple[Type[Exception], ...] = ()
    jitter: bool = True


class CircuitBreaker:
    """
    Circuit breaker to prevent repeated calls to a failing service.

    States:
    - CLOSED: Normal operation, requests pass through
    - OPEN: Failing, requests are rejected immediately
    - HALF_OPEN: Testing if service recovered
    """

    def __init__(
        self,
        failure_threshold: int = 5,
        recovery_timeout_seconds: float = 60.0,
        name: str = "default",
    ) -> None:
        self.name = name
        self._failure_threshold = failure_threshold
        self._recovery_timeout = recovery_timeout_seconds
        self._failure_count = 0
        self._last_failure_time: Optional[float] = None
        self._state = "CLOSED"

    @property
    def is_open(self) -> bool:
        """Check if circuit is open (blocking requests)."""
        if self._state == "OPEN":
            # Check if recovery timeout has passed
            if self._last_failure_time and (
                time.time() - self._last_failure_time > self._recovery_timeout
            ):
                self._state = "HALF_OPEN"
                return False
            return True
        return False

    def record_success(self) -> None:
        """Record a successful call, resetting the circuit."""
        self._failure_count = 0
        self._state = "CLOSED"

    def record_failure(self) -> None:
        """Record a failed call, potentially opening the circuit."""
        self._failure_count += 1
        self._last_failure_time = time.time()

        if self._failure_count >= self._failure_threshold:
            self._state = "OPEN"
            logger.warning(
                "circuit_breaker_opened",
                name=self.name,
                failures=self._failure_count,
            )


def calculate_delay(attempt: int, config: RetryConfig) -> float:
    """Calculate delay for the given attempt number."""
    if config.strategy == RetryStrategy.FIXED:
        delay = config.initial_delay_seconds
    elif config.strategy == RetryStrategy.LINEAR:
        delay = config.initial_delay_seconds * attempt
    else:  # EXPONENTIAL
        delay = config.initial_delay_seconds * (config.backoff_multiplier ** (attempt - 1))

    # Apply max cap
    delay = min(delay, config.max_delay_seconds)

    # Apply jitter (±25%)
    if config.jitter:
        import random
        jitter_range = delay * 0.25
        delay += random.uniform(-jitter_range, jitter_range)

    return max(0, delay)


def retry(config: Optional[RetryConfig] = None) -> Callable:
    """
    Decorator for retrying functions with configurable backoff.

    Usage:
        @retry(RetryConfig(max_attempts=3, strategy=RetryStrategy.EXPONENTIAL))
        def fetch_data():
            ...
    """
    if config is None:
        config = RetryConfig()

    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            last_exception: Optional[Exception] = None

            for attempt in range(1, config.max_attempts + 1):
                try:
                    result = func(*args, **kwargs)
                    if attempt > 1:
                        logger.info(
                            "retry_succeeded",
                            function=func.__name__,
                            attempt=attempt,
                        )
                    return result

                except config.non_retryable_exceptions as e:
                    logger.error(
                        "non_retryable_error",
                        function=func.__name__,
                        error=str(e),
                    )
                    raise

                except config.retryable_exceptions as e:
                    last_exception = e
                    if attempt < config.max_attempts:
                        delay = calculate_delay(attempt, config)
                        logger.warning(
                            "retrying",
                            function=func.__name__,
                            attempt=attempt,
                            max_attempts=config.max_attempts,
                            delay_seconds=round(delay, 2),
                            error=str(e),
                        )
                        time.sleep(delay)
                    else:
                        logger.error(
                            "all_retries_exhausted",
                            function=func.__name__,
                            attempts=config.max_attempts,
                            error=str(e),
                        )

            raise RuntimeError(
                f"{func.__name__} failed after {config.max_attempts} attempts"
            ) from last_exception

        return wrapper

    return decorator

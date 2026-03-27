"""Shared retry utility with exponential backoff and structured logging."""

import asyncio
from functools import wraps

import structlog


def with_retry(max_retries: int = 3, base_delay: float = 1.0):
    """Decorator that retries an async function with exponential backoff.

    Args:
        max_retries: Maximum number of retry attempts (default 3).
        base_delay: Base delay in seconds for exponential backoff (default 1.0).
                    Delay doubles each attempt: base_delay * 2^attempt.
    """
    def decorator(func):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            logger = structlog.get_logger()
            for attempt in range(max_retries + 1):
                try:
                    return await func(*args, **kwargs)
                except Exception as e:
                    if attempt == max_retries:
                        raise
                    delay = base_delay * (2 ** attempt)
                    logger.warning(
                        "retrying_operation",
                        attempt=attempt + 1,
                        max_retries=max_retries,
                        delay_seconds=delay,
                        operation=func.__name__,
                        error=str(e),
                    )
                    await asyncio.sleep(delay)
        return wrapper
    return decorator

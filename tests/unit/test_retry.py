"""Unit tests for shared retry utility."""

import asyncio
from unittest.mock import AsyncMock, patch

import pytest

from shared.retry import with_retry


def _make_async_mock(**kwargs):
    """Create an AsyncMock with __name__ set so @wraps-decorated code works."""
    mock = AsyncMock(**kwargs)
    mock.__name__ = "mock_operation"
    mock.__doc__ = None
    return mock


@pytest.mark.asyncio
async def test_with_retry_succeeds_first_attempt():
    """Function that succeeds on first call should not retry."""
    mock_fn = _make_async_mock(return_value="ok")
    decorated = with_retry(max_retries=3)(mock_fn)

    result = await decorated()

    assert result == "ok"
    assert mock_fn.call_count == 1


@pytest.mark.asyncio
async def test_with_retry_succeeds_after_failures():
    """Function that fails then succeeds should return the successful result."""
    mock_fn = _make_async_mock(side_effect=[ValueError("fail"), ValueError("fail"), "ok"])
    decorated = with_retry(max_retries=3, base_delay=0.0)(mock_fn)

    result = await decorated()

    assert result == "ok"
    assert mock_fn.call_count == 3


@pytest.mark.asyncio
async def test_with_retry_raises_after_max_retries():
    """Function that always fails should raise after max_retries attempts."""
    mock_fn = _make_async_mock(side_effect=ValueError("always fails"))
    decorated = with_retry(max_retries=2, base_delay=0.0)(mock_fn)

    with pytest.raises(ValueError, match="always fails"):
        await decorated()

    # 1 initial + 2 retries = 3 total calls
    assert mock_fn.call_count == 3


@pytest.mark.asyncio
async def test_with_retry_exponential_backoff():
    """Verify exponential backoff delays: base * 2^attempt."""
    mock_fn = _make_async_mock(side_effect=[ValueError("e1"), ValueError("e2"), "ok"])
    decorated = with_retry(max_retries=3, base_delay=1.0)(mock_fn)

    with patch("shared.retry.asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
        result = await decorated()

    assert result == "ok"
    # attempt 0 fail -> sleep(1.0 * 2^0 = 1.0)
    # attempt 1 fail -> sleep(1.0 * 2^1 = 2.0)
    assert mock_sleep.call_count == 2
    mock_sleep.assert_any_call(1.0)
    mock_sleep.assert_any_call(2.0)


@pytest.mark.asyncio
async def test_with_retry_logs_each_attempt():
    """Verify structlog warning is emitted for each retry with correct fields."""
    mock_fn = _make_async_mock(side_effect=[RuntimeError("err1"), RuntimeError("err2"), "ok"])
    decorated = with_retry(max_retries=3, base_delay=0.0)(mock_fn)

    with patch("shared.retry.structlog.get_logger") as mock_get_logger:
        mock_logger = mock_get_logger.return_value
        with patch("shared.retry.asyncio.sleep", new_callable=AsyncMock):
            await decorated()

    assert mock_logger.warning.call_count == 2

    # Check first retry log
    first_call = mock_logger.warning.call_args_list[0]
    assert first_call[0][0] == "retrying_operation"
    assert first_call[1]["attempt"] == 1
    assert first_call[1]["max_retries"] == 3
    assert first_call[1]["operation"] == "mock_operation"
    assert "err1" in first_call[1]["error"]

    # Check second retry log
    second_call = mock_logger.warning.call_args_list[1]
    assert second_call[1]["attempt"] == 2


@pytest.mark.asyncio
async def test_with_retry_preserves_function_metadata():
    """Decorated function should preserve original name and docstring."""

    @with_retry(max_retries=2)
    async def my_operation():
        """My docstring."""
        return 42

    assert my_operation.__name__ == "my_operation"
    assert my_operation.__doc__ == "My docstring."


@pytest.mark.asyncio
async def test_with_retry_passes_args_and_kwargs():
    """Arguments and keyword arguments should be forwarded correctly."""
    mock_fn = _make_async_mock(return_value="result")
    decorated = with_retry()(mock_fn)

    await decorated("a", "b", key="val")

    mock_fn.assert_called_once_with("a", "b", key="val")


@pytest.mark.asyncio
async def test_with_retry_default_max_retries():
    """Default max_retries should be 3, meaning 4 total attempts."""
    mock_fn = _make_async_mock(side_effect=ValueError("fail"))
    decorated = with_retry(base_delay=0.0)(mock_fn)

    with pytest.raises(ValueError):
        await decorated()

    assert mock_fn.call_count == 4  # 1 initial + 3 retries

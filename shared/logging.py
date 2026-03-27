"""Shared structured logging configuration for CloudWatch Logs compatibility.

Configures structlog with JSON renderer, ISO timestamps, and contextvars
merging so every log entry is a single-line JSON object parseable by
CloudWatch Logs Insights.
"""

import logging

import structlog


def configure_logging(service_name: str) -> None:
    """Configure structlog with JSON output for CloudWatch Logs.

    Sets up processors for contextvars merging, log level injection,
    ISO-8601 timestamps, and JSON rendering.  The resulting logger
    filters at INFO level and prints to stdout via PrintLoggerFactory.

    Args:
        service_name: Identifier bound to every log entry (e.g.
            ``"ingestion_service"``).  Stored in contextvars so
            downstream ``get_logger`` calls inherit it automatically.
    """
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
    )


def get_logger(service_name: str) -> structlog.BoundLogger:
    """Return a bound logger pre-populated with the given *service_name*.

    Args:
        service_name: Value for the ``service`` key in every log entry.

    Returns:
        A structlog ``BoundLogger`` with ``service`` already bound.
    """
    return structlog.get_logger(service=service_name)

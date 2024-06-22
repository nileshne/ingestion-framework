"""Structured logging utilities for ingestion jobs."""

import structlog
from typing import Any


def get_logger(name: str, **initial_context: Any) -> structlog.BoundLogger:
    """
    Get a structured logger instance.

    Uses structlog for JSON-formatted logs compatible with
    Databricks log delivery and Azure Monitor.

    Args:
        name: Logger name (typically module name).
        **initial_context: Key-value pairs to bind to all log entries.

    Returns:
        Configured structlog BoundLogger.
    """
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.BoundLogger,
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )

    logger = structlog.get_logger(name)

    if initial_context:
        logger = logger.bind(**initial_context)

    return logger


class IngestionLogContext:
    """Context manager for enriching logs during an ingestion run."""

    def __init__(self, job_name: str, source: str, target: str) -> None:
        self.job_name = job_name
        self.source = source
        self.target = target
        self.logger = get_logger(
            "ingestion",
            job_name=job_name,
            source=source,
            target=target,
        )

    def __enter__(self) -> structlog.BoundLogger:
        self.logger.info("ingestion_started")
        return self.logger

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if exc_type:
            self.logger.error(
                "ingestion_failed",
                error_type=exc_type.__name__,
                error_message=str(exc_val),
            )
        else:
            self.logger.info("ingestion_completed")

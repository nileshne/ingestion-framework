"""Metrics collection for ingestion pipeline monitoring."""

import time
from dataclasses import dataclass, field
from typing import Optional

from ingestion_framework.utils.logging import get_logger

logger = get_logger(__name__)


@dataclass
class IngestionMetrics:
    """Metrics captured during an ingestion run."""

    records_read: int = 0
    records_written: int = 0
    records_rejected: int = 0
    bytes_processed: int = 0
    partitions_written: int = 0
    duration_seconds: float = 0.0
    retries: int = 0
    schema_version: str = ""
    source_file_count: int = 0
    errors: list[str] = field(default_factory=list)

    @property
    def success_rate(self) -> float:
        """Calculate ingestion success rate."""
        total = self.records_read
        if total == 0:
            return 0.0
        return (self.records_written / total) * 100.0

    @property
    def rejection_rate(self) -> float:
        """Calculate record rejection rate."""
        total = self.records_read
        if total == 0:
            return 0.0
        return (self.records_rejected / total) * 100.0


class MetricsCollector:
    """Collects and reports metrics for ingestion jobs."""

    def __init__(self, job_name: str, source: str, target: str) -> None:
        self.job_name = job_name
        self.source = source
        self.target = target
        self.metrics = IngestionMetrics()
        self._start_time: Optional[float] = None

    def start(self) -> None:
        """Mark the start of an ingestion job."""
        self._start_time = time.time()
        logger.info("metrics_collection_started", job_name=self.job_name)

    def stop(self) -> IngestionMetrics:
        """Mark the end and calculate duration."""
        if self._start_time:
            self.metrics.duration_seconds = time.time() - self._start_time

        self._emit_metrics()
        return self.metrics

    def record_read(self, count: int) -> None:
        """Record number of records read from source."""
        self.metrics.records_read += count

    def record_written(self, count: int) -> None:
        """Record number of records written to target."""
        self.metrics.records_written += count

    def record_rejected(self, count: int, reason: str = "") -> None:
        """Record rejected records with optional reason."""
        self.metrics.records_rejected += count
        if reason:
            self.metrics.errors.append(f"Rejected {count} records: {reason}")

    def record_retry(self) -> None:
        """Record a retry attempt."""
        self.metrics.retries += 1

    def _emit_metrics(self) -> None:
        """Emit metrics to logging backend for dashboard consumption."""
        logger.info(
            "ingestion_metrics",
            job_name=self.job_name,
            source=self.source,
            target=self.target,
            records_read=self.metrics.records_read,
            records_written=self.metrics.records_written,
            records_rejected=self.metrics.records_rejected,
            duration_seconds=round(self.metrics.duration_seconds, 2),
            success_rate=round(self.metrics.success_rate, 2),
            retries=self.metrics.retries,
        )

"""Base connector interface for all ingestion sources."""

from abc import ABC, abstractmethod
from typing import Optional

from pyspark.sql import DataFrame, SparkSession

from ingestion_framework.config.settings import IngestionConfig
from ingestion_framework.utils.logging import get_logger
from ingestion_framework.utils.metrics import MetricsCollector


class BaseConnector(ABC):
    """
    Abstract base class for all ingestion connectors.

    Provides common lifecycle management, metrics collection,
    retry logic, and Delta Lake write operations.
    """

    def __init__(self, config: IngestionConfig, spark: Optional[SparkSession] = None) -> None:
        self.config = config
        self.spark = spark or SparkSession.getActiveSession()
        self.logger = get_logger(
            self.__class__.__name__,
            source=config.source_path,
            target=config.target_table,
        )
        self.metrics = MetricsCollector(
            job_name=self.__class__.__name__,
            source=config.source_path,
            target=config.target_table,
        )

    @abstractmethod
    def read(self) -> DataFrame:
        """Read data from the source and return a DataFrame."""
        ...

    @abstractmethod
    def validate(self, df: DataFrame) -> DataFrame:
        """Apply data quality validations. Returns validated DataFrame."""
        ...

    def write(self, df: DataFrame) -> None:
        """Write DataFrame to Delta Lake target table."""
        target = self.config.target

        writer = df.write.format("delta").mode(target.mode.value)

        if target.partition_columns:
            writer = writer.partitionBy(*target.partition_columns)

        writer.saveAsTable(f"{target.catalog}.{target.schema}.{target.table}")

        record_count = df.count()
        self.metrics.record_written(record_count)
        # Unpersist cached DataFrames to prevent memory leaks on shared clusters.
        # Without this, repeated ingestion runs on interactive clusters accumulate
        # cached plans and cause OOM after ~15 sequential jobs (NPT-201).
        df.unpersist()

        self.logger.info(
            "write_completed",
            records=record_count,
            table=f"{target.catalog}.{target.schema}.{target.table}",
        )

    def ingest(self) -> None:
        """
        Execute the full ingestion pipeline: read → validate → write.

        Includes retry logic and metrics collection.
        """
        self.metrics.start()

        retries = 0
        last_error: Optional[Exception] = None

        while retries <= self.config.max_retries:
            try:
                self.logger.info("ingestion_attempt", attempt=retries + 1)

                df = self.read()
                self.metrics.record_read(df.count())

                df_validated = self.validate(df)
                self.write(df_validated)

                self.metrics.stop()
                return

            except Exception as e:
                last_error = e
                retries += 1
                self.metrics.record_retry()
                self.logger.warning(
                    "ingestion_retry",
                    attempt=retries,
                    max_retries=self.config.max_retries,
                    error=str(e),
                )

                if retries > self.config.max_retries:
                    break

                import time
                time.sleep(self.config.retry_delay_seconds)

        self.metrics.stop()
        self.logger.error("ingestion_failed_all_retries", error=str(last_error))
        raise RuntimeError(
            f"Ingestion failed after {self.config.max_retries} retries: {last_error}"
        ) from last_error

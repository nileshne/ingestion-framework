"""Parquet file connector for batch ingestion."""

from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ingestion_framework.config.settings import IngestionConfig
from ingestion_framework.connectors.base import BaseConnector
from ingestion_framework.utils.udfs import add_ingestion_metadata


class ParquetConnector(BaseConnector):
    """
    Connector for ingesting Parquet files from cloud storage.

    Optimized for large-scale batch loads with partition discovery
    and predicate pushdown support.

    Reference: NPT-110 (migrate legacy Hive tables to Delta Lake)
    """

    def __init__(
        self,
        config: IngestionConfig,
        spark: Optional[SparkSession] = None,
        partition_discovery: bool = True,
        merge_schema: bool = False,
    ) -> None:
        super().__init__(config, spark)
        self._partition_discovery = partition_discovery
        self._merge_schema = merge_schema

    def read(self) -> DataFrame:
        """Read Parquet files with partition discovery."""
        reader = self.spark.read.format("parquet")

        if self._merge_schema:
            reader = reader.option("mergeSchema", "true")

        if self._partition_discovery:
            reader = reader.option("recursiveFileLookup", "false")
            reader = reader.option("pathGlobFilter", "*.parquet")

        df = reader.load(self.config.source_path)

        # Add metadata columns
        metadata_cols = add_ingestion_metadata(
            source_name=self.config.source_path,
            schema_version=self.config.schema_version,
        )
        for col_name, col_expr in metadata_cols.items():
            df = df.withColumn(col_name, col_expr)

        # Add source file path for lineage
        df = df.withColumn("_source_file", F.input_file_name())

        self.logger.info(
            "parquet_read_completed",
            record_count=df.count(),
            columns=len(df.columns),
        )
        return df

    def validate(self, df: DataFrame) -> DataFrame:
        """Validate Parquet data (schema is already enforced by format)."""
        # Parquet has built-in schema enforcement, so validation is lighter
        initial_count = df.count()

        # Check for completely null rows
        non_metadata_cols = [c for c in df.columns if not c.startswith("_")]
        null_row_filter = F.lit(True)
        for col_name in non_metadata_cols:
            null_row_filter = null_row_filter & F.col(col_name).isNull()

        null_rows = df.filter(null_row_filter).count()
        if null_rows > 0:
            self.logger.warning("null_rows_detected", count=null_rows)
            self.metrics.record_rejected(null_rows, reason="all_columns_null")
            df = df.filter(~null_row_filter)

        # Duplicate check if enabled
        if self.config.quality.duplicate_check:
            df = self._remove_duplicates(df, non_metadata_cols)

        final_count = df.count()
        self.logger.info(
            "parquet_validation_completed",
            initial=initial_count,
            final=final_count,
        )
        return df

    def _remove_duplicates(self, df: DataFrame, columns: list[str]) -> DataFrame:
        """Remove exact duplicate rows."""
        initial = df.count()
        df = df.dropDuplicates(columns)
        removed = initial - df.count()

        if removed > 0:
            self.logger.info("duplicates_removed", count=removed)
            self.metrics.record_rejected(removed, reason="duplicate")

        return df

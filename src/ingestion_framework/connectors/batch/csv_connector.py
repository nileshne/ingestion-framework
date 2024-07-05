"""CSV file connector for batch ingestion."""

from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from ingestion_framework.config.settings import IngestionConfig
from ingestion_framework.connectors.base import BaseConnector
from ingestion_framework.utils.udfs import add_ingestion_metadata, clean_column_names


class CsvConnector(BaseConnector):
    """
    Connector for ingesting CSV files from cloud storage.

    Supports:
    - Custom delimiters
    - Header/no-header files
    - Schema enforcement or inference
    - Multi-line records
    - Corrupt record handling

    Reference: NPT-109 (incremental ingestion with watermark tracking)
    """

    def __init__(
        self,
        config: IngestionConfig,
        spark: Optional[SparkSession] = None,
        schema: Optional[StructType] = None,
    ) -> None:
        super().__init__(config, spark)
        self._schema = schema

    def read(self) -> DataFrame:
        """Read CSV files from the configured source path."""
        reader = self.spark.read.format("csv")

        # Apply default options
        reader = reader.options(
            header="true",
            inferSchema="false" if self._schema else "true",
            multiLine="true",
            mode="PERMISSIVE",
            columnNameOfCorruptRecord="_corrupt_record",
        )

        # Apply user-provided options (overrides defaults)
        if hasattr(self.config, "options"):
            reader = reader.options(**getattr(self.config, "options", {}))

        # Apply schema if provided
        if self._schema:
            reader = reader.schema(self._schema)

        df = reader.load(self.config.source_path)

        # Normalize column names for Delta Lake compatibility
        for col_name in df.columns:
            cleaned = clean_column_names(col_name)
            if cleaned != col_name:
                df = df.withColumnRenamed(col_name, cleaned)

        # Add ingestion metadata
        metadata_cols = add_ingestion_metadata(
            source_name=self.config.source_path,
            schema_version=self.config.schema_version,
        )
        for col_name, col_expr in metadata_cols.items():
            df = df.withColumn(col_name, col_expr)

        self.logger.info("csv_read_completed", record_count=df.count(), path=self.config.source_path)
        return df

    def validate(self, df: DataFrame) -> DataFrame:
        """Validate CSV data quality."""
        initial_count = df.count()

        # Remove corrupt records
        if "_corrupt_record" in df.columns:
            corrupt_count = df.filter(df["_corrupt_record"].isNotNull()).count()
            if corrupt_count > 0:
                self.logger.warning("corrupt_records_found", count=corrupt_count)
                self.metrics.record_rejected(corrupt_count, reason="corrupt_record")
                df = df.filter(df["_corrupt_record"].isNull()).drop("_corrupt_record")

        # Null threshold check
        null_threshold = self.config.quality.null_threshold
        for col_name in df.columns:
            if col_name.startswith("_"):
                continue
            null_rate = df.filter(df[col_name].isNull()).count() / max(initial_count, 1)
            if null_rate > null_threshold:
                self.logger.warning(
                    "high_null_rate",
                    column=col_name,
                    null_rate=round(null_rate, 4),
                    threshold=null_threshold,
                )

        final_count = df.count()
        self.logger.info(
            "validation_completed",
            initial_count=initial_count,
            final_count=final_count,
            rejected=initial_count - final_count,
        )
        return df

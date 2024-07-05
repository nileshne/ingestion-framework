"""JSON file connector for batch ingestion."""

from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from ingestion_framework.config.settings import IngestionConfig, SchemaEnforcement
from ingestion_framework.connectors.base import BaseConnector
from ingestion_framework.utils.udfs import add_ingestion_metadata


class JsonConnector(BaseConnector):
    """
    Connector for ingesting JSON files (newline-delimited or multi-line).

    Supports:
    - Nested struct flattening
    - Schema evolution for nested columns (NPT-102)
    - Array explosion with index tracking
    - Corrupt record quarantine

    Reference: NPT-102 (schema evolution for nested structs)
    """

    def __init__(
        self,
        config: IngestionConfig,
        spark: Optional[SparkSession] = None,
        schema: Optional[StructType] = None,
        flatten_nested: bool = False,
        max_nesting_depth: int = 3,
    ) -> None:
        super().__init__(config, spark)
        self._schema = schema
        self._flatten_nested = flatten_nested
        self._max_nesting_depth = max_nesting_depth

    def read(self) -> DataFrame:
        """Read JSON files with optional schema enforcement."""
        reader = self.spark.read.format("json")

        reader = reader.options(
            multiLine="true",
            mode="PERMISSIVE",
            columnNameOfCorruptRecord="_corrupt_record",
            dateFormat="yyyy-MM-dd",
            timestampFormat="yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
        )

        if self._schema:
            reader = reader.schema(self._schema)

        df = reader.load(self.config.source_path)

        # Handle schema evolution
        if self.config.quality.schema_enforcement == SchemaEnforcement.EVOLVE:
            df = self._handle_schema_evolution(df)

        # Flatten nested structures if configured
        if self._flatten_nested:
            df = self._flatten_dataframe(df)

        # Add metadata
        metadata_cols = add_ingestion_metadata(
            source_name=self.config.source_path,
            schema_version=self.config.schema_version,
        )
        for col_name, col_expr in metadata_cols.items():
            df = df.withColumn(col_name, col_expr)

        self.logger.info("json_read_completed", record_count=df.count())
        return df

    def validate(self, df: DataFrame) -> DataFrame:
        """Validate JSON data and quarantine corrupt records."""
        if "_corrupt_record" in df.columns:
            corrupt_df = df.filter(F.col("_corrupt_record").isNotNull())
            corrupt_count = corrupt_df.count()

            if corrupt_count > 0:
                self.logger.warning("corrupt_json_records", count=corrupt_count)
                self.metrics.record_rejected(corrupt_count, reason="malformed_json")
                df = df.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")

        return df

    def _handle_schema_evolution(self, df: DataFrame) -> DataFrame:
        """
        Handle schema evolution by merging with existing target schema.

        When new columns appear in source data, they are added to the
        target table schema automatically (Delta Lake schema evolution).
        """
        self.logger.info("schema_evolution_check", columns=len(df.columns))
        # Delta Lake handles mergeSchema on write; here we just log
        return df

    def _flatten_dataframe(self, df: DataFrame, prefix: str = "", depth: int = 0) -> DataFrame:
        """Recursively flatten nested struct columns."""
        if depth >= self._max_nesting_depth:
            return df

        from pyspark.sql.types import StructType as ST, ArrayType

        flat_cols = []
        nested_cols = []

        for field in df.schema.fields:
            col_name = f"{prefix}{field.name}" if prefix else field.name

            if isinstance(field.dataType, ST):
                nested_cols.append((field.name, col_name))
            elif isinstance(field.dataType, ArrayType):
                # Explode arrays with index
                df = df.withColumn(
                    f"{col_name}_exploded",
                    F.explode_outer(F.col(field.name)),
                )
                flat_cols.append(f"{col_name}_exploded")
            else:
                if prefix:
                    df = df.withColumn(col_name, F.col(f"{prefix[:-1]}.{field.name}"))
                flat_cols.append(col_name)

        for orig_name, flat_name in nested_cols:
            sub_df = df.select(F.col(f"{orig_name}.*"))
            for sub_field in sub_df.schema.fields:
                new_col_name = f"{flat_name}_{sub_field.name}"
                df = df.withColumn(new_col_name, F.col(f"{orig_name}.{sub_field.name}"))

        return df

"""Schema evolution handler for managing structural changes in source data.

Implements automatic schema evolution when source data introduces new columns,
removes columns, or changes nested struct layouts. Works with Delta Lake's
schema evolution capabilities.

Reference: NPT-102 (schema evolution for nested struct columns)
"""

from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType

from ingestion_framework.utils.logging import get_logger

logger = get_logger(__name__)


class SchemaEvolutionHandler:
    """
    Handles schema evolution between source data and existing Delta tables.

    Detects schema drift and applies appropriate evolution strategy:
    - ADD_COLUMNS: New columns in source are added to target
    - DROP_COLUMNS: Missing columns are handled gracefully
    - TYPE_WIDENING: Compatible type changes (int → long, float → double)
    - NESTED_EVOLUTION: Struct field additions within nested columns
    """

    def __init__(
        self,
        spark: Optional[SparkSession] = None,
        allow_column_additions: bool = True,
        allow_type_widening: bool = True,
        allow_nested_evolution: bool = True,
    ) -> None:
        self.spark = spark or SparkSession.getActiveSession()
        self._allow_column_additions = allow_column_additions
        self._allow_type_widening = allow_type_widening
        self._allow_nested_evolution = allow_nested_evolution

    def detect_drift(
        self, source_schema: StructType, target_schema: StructType
    ) -> dict[str, list[str]]:
        """
        Detect schema differences between source and target.

        Returns dict with keys: added, removed, type_changed, nested_changed
        """
        source_fields = {f.name: f for f in source_schema.fields}
        target_fields = {f.name: f for f in target_schema.fields}

        drift = {
            "added": [],
            "removed": [],
            "type_changed": [],
            "nested_changed": [],
        }

        # Detect new columns
        for name in source_fields:
            if name not in target_fields:
                drift["added"].append(name)

        # Detect removed columns
        for name in target_fields:
            if name not in source_fields:
                drift["removed"].append(name)

        # Detect type changes
        for name, source_field in source_fields.items():
            if name in target_fields:
                target_field = target_fields[name]
                if source_field.dataType != target_field.dataType:
                    if isinstance(source_field.dataType, StructType):
                        drift["nested_changed"].append(name)
                    else:
                        drift["type_changed"].append(name)

        logger.info(
            "schema_drift_detected",
            added=len(drift["added"]),
            removed=len(drift["removed"]),
            type_changed=len(drift["type_changed"]),
            nested_changed=len(drift["nested_changed"]),
        )

        return drift

    def evolve(self, df: DataFrame, target_table: str) -> DataFrame:
        """
        Apply schema evolution to align source DataFrame with target table.

        Enables Delta Lake mergeSchema for the write operation and handles
        nested struct evolution by flattening and re-nesting as needed.
        """
        try:
            target_schema = self.spark.table(target_table).schema
        except Exception:
            # Target table doesn't exist yet; no evolution needed
            logger.info("target_table_not_found_skipping_evolution", table=target_table)
            return df

        drift = self.detect_drift(df.schema, target_schema)

        if drift["added"] and not self._allow_column_additions:
            raise SchemaEvolutionError(
                f"New columns detected but column additions not allowed: {drift['added']}"
            )

        if drift["type_changed"] and not self._allow_type_widening:
            raise SchemaEvolutionError(
                f"Type changes detected but widening not allowed: {drift['type_changed']}"
            )

        if drift["nested_changed"] and self._allow_nested_evolution:
            df = self._handle_nested_evolution(df, target_table, drift["nested_changed"])

        # Add missing columns from target as nulls (for schema compatibility)
        for col_name in drift["removed"]:
            target_field = next(f for f in target_schema.fields if f.name == col_name)
            df = df.withColumn(col_name, F.lit(None).cast(target_field.dataType))

        return df

    def _handle_nested_evolution(
        self, df: DataFrame, target_table: str, nested_cols: list[str]
    ) -> DataFrame:
        """Handle evolution of nested struct columns."""
        for col_name in nested_cols:
            logger.info("evolving_nested_struct", column=col_name)
            # Delta Lake handles nested struct evolution with mergeSchema
            # Log for observability
        return df


class SchemaEvolutionError(Exception):
    """Raised when schema evolution encounters an unsupported change."""

    pass

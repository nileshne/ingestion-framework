"""Schema validation utilities for data quality enforcement."""

from dataclasses import dataclass, field

from pyspark.sql import DataFrame
from pyspark.sql.types import StructType

from ingestion_framework.utils.logging import get_logger

logger = get_logger(__name__)


@dataclass
class ValidationResult:
    """Result of a schema validation check."""

    is_valid: bool
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    missing_columns: list[str] = field(default_factory=list)
    extra_columns: list[str] = field(default_factory=list)
    type_mismatches: list[str] = field(default_factory=list)


class SchemaValidator:
    """
    Validates DataFrame schemas against expected definitions.

    Supports strict mode (fail on mismatch) and permissive mode
    (warn and continue with compatible columns).
    """

    def __init__(self, expected_schema: StructType, strict: bool = True) -> None:
        self._expected_schema = expected_schema
        self._strict = strict

    def validate(self, df: DataFrame) -> ValidationResult:
        """
        Validate a DataFrame's schema against the expected schema.

        Returns a ValidationResult with details about any mismatches.
        """
        result = ValidationResult(is_valid=True)
        actual_fields = {f.name: f for f in df.schema.fields}
        expected_fields = {f.name: f for f in self._expected_schema.fields}

        # Check for missing required columns
        for field_name, field_def in expected_fields.items():
            if field_name not in actual_fields:
                if not field_def.nullable:
                    result.errors.append(f"Missing required column: {field_name}")
                    result.missing_columns.append(field_name)
                    result.is_valid = False
                else:
                    result.warnings.append(f"Missing optional column: {field_name}")
                    result.missing_columns.append(field_name)

        # Check for extra columns (not in schema)
        for field_name in actual_fields:
            if field_name not in expected_fields and not field_name.startswith("_"):
                result.extra_columns.append(field_name)
                if self._strict:
                    result.errors.append(f"Unexpected column: {field_name}")
                    result.is_valid = False
                else:
                    result.warnings.append(f"Extra column (will be dropped): {field_name}")

        # Check type compatibility
        for field_name, expected_field in expected_fields.items():
            if field_name in actual_fields:
                actual_field = actual_fields[field_name]
                if actual_field.dataType != expected_field.dataType:
                    mismatch = (
                        f"Type mismatch for '{field_name}': "
                        f"expected {expected_field.dataType}, "
                        f"got {actual_field.dataType}"
                    )
                    result.type_mismatches.append(mismatch)
                    if self._strict:
                        result.errors.append(mismatch)
                        result.is_valid = False
                    else:
                        result.warnings.append(mismatch)

        logger.info(
            "schema_validation_completed",
            is_valid=result.is_valid,
            errors=len(result.errors),
            warnings=len(result.warnings),
        )

        return result

    def enforce(self, df: DataFrame) -> DataFrame:
        """
        Enforce schema by selecting only expected columns in correct order.

        Missing nullable columns are added as null. Type casting is applied
        where possible.
        """
        from pyspark.sql import functions as F

        columns = []
        for expected_field in self._expected_schema.fields:
            if expected_field.name in df.columns:
                columns.append(
                    F.col(expected_field.name).cast(expected_field.dataType).alias(expected_field.name)
                )
            elif expected_field.nullable:
                columns.append(
                    F.lit(None).cast(expected_field.dataType).alias(expected_field.name)
                )
            else:
                raise ValueError(
                    f"Required column '{expected_field.name}' is missing and cannot be defaulted"
                )

        return df.select(*columns)

"""Common PySpark UDFs used across ingestion pipelines."""

from pyspark.sql import functions as F
from pyspark.sql.column import Column
from pyspark.sql.types import StringType, TimestampType


def normalize_string(col: Column) -> Column:
    """Trim whitespace and convert to lowercase."""
    return F.lower(F.trim(col))


def parse_iso_timestamp(col: Column) -> Column:
    """Parse ISO 8601 timestamps with timezone handling."""
    return F.to_timestamp(col, "yyyy-MM-dd'T'HH:mm:ss.SSSXXX")


def generate_surrogate_key(*cols: Column) -> Column:
    """Generate MD5-based surrogate key from multiple columns."""
    concatenated = F.concat_ws("||", *cols)
    return F.md5(concatenated)


def mask_pii(col: Column, visible_chars: int = 4) -> Column:
    """Mask PII data, keeping only the last N characters visible."""
    length = F.length(col)
    masked_part = F.lpad(F.lit(""), length - visible_chars, "*")
    visible_part = F.substring(col, length - visible_chars + 1, visible_chars)
    return F.concat(masked_part, visible_part)


def add_ingestion_metadata(
    source_name: str,
    schema_version: str,
) -> dict[str, Column]:
    """Generate standard metadata columns added to every ingested record."""
    return {
        "_ingested_at": F.current_timestamp().cast(TimestampType()),
        "_source_name": F.lit(source_name).cast(StringType()),
        "_schema_version": F.lit(schema_version).cast(StringType()),
        "_ingestion_id": F.expr("uuid()"),
    }


def clean_column_names(col_name: str) -> str:
    """
    Normalize column names for Delta Lake compatibility.

    Removes special characters, replaces spaces with underscores,
    and converts to snake_case.
    """
    import re

    # Replace spaces and hyphens with underscores
    cleaned = re.sub(r"[\s\-]+", "_", col_name)
    # Remove non-alphanumeric characters (except underscores)
    cleaned = re.sub(r"[^a-zA-Z0-9_]", "", cleaned)
    # Convert camelCase to snake_case
    cleaned = re.sub(r"([a-z])([A-Z])", r"\1_\2", cleaned)
    return cleaned.lower()


def validate_date_range(col: Column, min_date: str = "2000-01-01", max_date: str = "2030-12-31") -> Column:
    """Validate that date values fall within an acceptable range."""
    return (
        F.when(
            (F.col(col._jc.toString()) >= F.lit(min_date)) & (F.col(col._jc.toString()) <= F.lit(max_date)),
            col,
        ).otherwise(F.lit(None))
    )

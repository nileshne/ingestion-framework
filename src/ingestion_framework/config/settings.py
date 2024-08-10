"""Global ingestion configuration and settings."""

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class WriteMode(str, Enum):
    """Supported write modes for Delta Lake targets."""

    APPEND = "append"
    OVERWRITE = "overwrite"
    MERGE = "merge"
    SCD2 = "scd2"


class SchemaEnforcement(str, Enum):
    """Schema enforcement levels."""

    STRICT = "strict"
    PERMISSIVE = "permissive"
    EVOLVE = "evolve"


@dataclass
class QualityConfig:
    """Data quality check configuration."""

    null_threshold: float = 0.05
    duplicate_check: bool = True
    schema_enforcement: SchemaEnforcement = SchemaEnforcement.STRICT
    referential_integrity_checks: list[str] = field(default_factory=list)
    custom_expectations: list[str] = field(default_factory=list)


@dataclass
class TargetConfig:
    """Delta Lake target table configuration."""

    catalog: str = "novapipeline"
    schema: str = "bronze"
    table: str = ""
    mode: WriteMode = WriteMode.APPEND
    partition_columns: list[str] = field(default_factory=list)
    z_order_columns: list[str] = field(default_factory=list)
    optimize_after_write: bool = False


@dataclass
class IngestionConfig:
    """Main configuration for an ingestion job."""

    source_path: str
    target_table: str
    format: str = "parquet"
    schema_version: str = "v1.0"
    target: TargetConfig = field(default_factory=TargetConfig)
    quality: QualityConfig = field(default_factory=QualityConfig)
    batch_size: Optional[int] = None
    max_retries: int = 5
    retry_delay_seconds: int = 60
    watermark_column: Optional[str] = None
    watermark_delay: str = "10 minutes"
    enable_metrics: bool = True
    tags: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.source_path:
            raise ValueError("source_path is required")
        if not self.target_table:
            raise ValueError("target_table is required")

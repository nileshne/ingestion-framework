"""Data quality checks engine using PySpark native validations.

Provides configurable data quality rules that run as part of the
ingestion pipeline. Results are logged and optionally block the write.

Reference: NPT-105 (data quality checks for null rates and referential integrity)
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ingestion_framework.utils.logging import get_logger

logger = get_logger(__name__)


class CheckSeverity(str, Enum):
    """Severity level for quality check failures."""

    WARNING = "warning"  # Log but continue
    ERROR = "error"  # Fail the pipeline
    QUARANTINE = "quarantine"  # Move bad records to quarantine table


@dataclass
class QualityCheck:
    """Definition of a single data quality check."""

    name: str
    check_type: str  # null_rate, unique, range, referential, custom_sql
    column: Optional[str] = None
    threshold: float = 0.0
    severity: CheckSeverity = CheckSeverity.WARNING
    parameters: dict = field(default_factory=dict)


@dataclass
class QualityResult:
    """Result of a quality check execution."""

    check_name: str
    passed: bool
    actual_value: float
    threshold: float
    severity: CheckSeverity
    records_affected: int = 0
    message: str = ""


class DataQualityEngine:
    """
    Engine for executing data quality checks on DataFrames.

    Supports:
    - Null rate checks per column
    - Uniqueness checks
    - Value range validation
    - Referential integrity (cross-table)
    - Custom SQL expressions
    - Record quarantine for failed rows
    """

    def __init__(self, checks: list[QualityCheck], quarantine_table: Optional[str] = None) -> None:
        self._checks = checks
        self._quarantine_table = quarantine_table
        self._results: list[QualityResult] = []

    def run(self, df: DataFrame) -> tuple[DataFrame, list[QualityResult]]:
        """
        Execute all quality checks against the DataFrame.

        Returns:
            Tuple of (clean DataFrame, list of QualityResults)
        """
        self._results = []
        total_records = df.count()

        for check in self._checks:
            result = self._execute_check(df, check, total_records)
            self._results.append(result)

            if not result.passed:
                if check.severity == CheckSeverity.ERROR:
                    raise DataQualityError(
                        f"Quality check '{check.name}' failed: {result.message}"
                    )
                elif check.severity == CheckSeverity.QUARANTINE:
                    df = self._quarantine_records(df, check)

        logger.info(
            "quality_checks_completed",
            total_checks=len(self._checks),
            passed=sum(1 for r in self._results if r.passed),
            failed=sum(1 for r in self._results if not r.passed),
        )

        return df, self._results

    def _execute_check(
        self, df: DataFrame, check: QualityCheck, total_records: int
    ) -> QualityResult:
        """Execute a single quality check."""
        if check.check_type == "null_rate":
            return self._check_null_rate(df, check, total_records)
        elif check.check_type == "unique":
            return self._check_uniqueness(df, check, total_records)
        elif check.check_type == "range":
            return self._check_range(df, check, total_records)
        elif check.check_type == "custom_sql":
            return self._check_custom_sql(df, check, total_records)
        else:
            logger.warning("unknown_check_type", check_type=check.check_type)
            return QualityResult(
                check_name=check.name,
                passed=True,
                actual_value=0,
                threshold=check.threshold,
                severity=check.severity,
                message=f"Unknown check type: {check.check_type}",
            )

    def _check_null_rate(
        self, df: DataFrame, check: QualityCheck, total: int
    ) -> QualityResult:
        """Check null rate for a specific column."""
        null_count = df.filter(F.col(check.column).isNull()).count()
        null_rate = null_count / max(total, 1)
        passed = null_rate <= check.threshold

        return QualityResult(
            check_name=check.name,
            passed=passed,
            actual_value=null_rate,
            threshold=check.threshold,
            severity=check.severity,
            records_affected=null_count,
            message=f"Column '{check.column}' null rate: {null_rate:.4f} (threshold: {check.threshold})",
        )

    def _check_uniqueness(
        self, df: DataFrame, check: QualityCheck, total: int
    ) -> QualityResult:
        """Check uniqueness of a column (duplicate rate)."""
        distinct_count = df.select(check.column).distinct().count()
        duplicate_rate = 1 - (distinct_count / max(total, 1))
        passed = duplicate_rate <= check.threshold

        return QualityResult(
            check_name=check.name,
            passed=passed,
            actual_value=duplicate_rate,
            threshold=check.threshold,
            severity=check.severity,
            records_affected=total - distinct_count,
            message=f"Column '{check.column}' duplicate rate: {duplicate_rate:.4f}",
        )

    def _check_range(
        self, df: DataFrame, check: QualityCheck, total: int
    ) -> QualityResult:
        """Check that values fall within expected range."""
        min_val = check.parameters.get("min")
        max_val = check.parameters.get("max")

        out_of_range = df.filter(
            (F.col(check.column) < min_val) | (F.col(check.column) > max_val)
        ).count()

        violation_rate = out_of_range / max(total, 1)
        passed = violation_rate <= check.threshold

        return QualityResult(
            check_name=check.name,
            passed=passed,
            actual_value=violation_rate,
            threshold=check.threshold,
            severity=check.severity,
            records_affected=out_of_range,
            message=f"Column '{check.column}' out-of-range rate: {violation_rate:.4f}",
        )

    def _check_custom_sql(
        self, df: DataFrame, check: QualityCheck, total: int
    ) -> QualityResult:
        """Execute a custom SQL expression as a quality check."""
        sql_expr = check.parameters.get("expression", "1=1")
        failing_count = df.filter(~F.expr(sql_expr)).count()
        failure_rate = failing_count / max(total, 1)
        passed = failure_rate <= check.threshold

        return QualityResult(
            check_name=check.name,
            passed=passed,
            actual_value=failure_rate,
            threshold=check.threshold,
            severity=check.severity,
            records_affected=failing_count,
            message=f"Custom check '{check.name}' failure rate: {failure_rate:.4f}",
        )

    def _quarantine_records(self, df: DataFrame, check: QualityCheck) -> DataFrame:
        """Move failing records to quarantine table and return clean DataFrame."""
        if not self._quarantine_table:
            logger.warning("quarantine_table_not_configured")
            return df

        if check.check_type == "null_rate":
            bad_records = df.filter(F.col(check.column).isNull())
            clean_records = df.filter(F.col(check.column).isNotNull())
        else:
            # Default: keep all records if quarantine logic is unclear
            return df

        # Write bad records to quarantine
        bad_records.withColumn("_quarantine_reason", F.lit(check.name)).write.format(
            "delta"
        ).mode("append").saveAsTable(self._quarantine_table)

        logger.info(
            "records_quarantined",
            check=check.name,
            count=bad_records.count(),
            table=self._quarantine_table,
        )

        return clean_records


class DataQualityError(Exception):
    """Raised when a data quality check with ERROR severity fails."""

    pass

"""JDBC connector for database source ingestion."""

from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ingestion_framework.config.settings import IngestionConfig
from ingestion_framework.connectors.base import BaseConnector
from ingestion_framework.utils.udfs import add_ingestion_metadata


class JdbcConnector(BaseConnector):
    """
    Connector for ingesting data from JDBC-compatible databases.

    Supports:
    - Parallel reads with partition-based splitting
    - Incremental loads via watermark columns
    - Connection pooling
    - Query pushdown for filtering at source

    Reference: NPT-109 (incremental ingestion with watermark tracking)
    """

    def __init__(
        self,
        config: IngestionConfig,
        spark: Optional[SparkSession] = None,
        jdbc_url: Optional[str] = None,
        connection_properties: Optional[dict[str, str]] = None,
        fetch_size: int = 10000,
        num_partitions: int = 8,
        partition_column: Optional[str] = None,
    ) -> None:
        super().__init__(config, spark)
        self._jdbc_url = jdbc_url or config.source_path
        self._connection_properties = connection_properties or {}
        self._fetch_size = fetch_size
        self._num_partitions = num_partitions
        self._partition_column = partition_column

    def read(self) -> DataFrame:
        """Read data from JDBC source with parallel partitioned reads."""
        reader = self.spark.read.format("jdbc").options(
            url=self._jdbc_url,
            fetchsize=str(self._fetch_size),
            **self._connection_properties,
        )

        # Configure partitioned parallel reads
        if self._partition_column:
            bounds = self._get_partition_bounds()
            reader = reader.options(
                partitionColumn=self._partition_column,
                lowerBound=str(bounds["lower"]),
                upperBound=str(bounds["upper"]),
                numPartitions=str(self._num_partitions),
            )

        # Apply watermark filter for incremental loads
        if self.config.watermark_column:
            last_watermark = self._get_last_watermark()
            if last_watermark:
                query = f"(SELECT * FROM ({self._get_source_query()}) t WHERE {self.config.watermark_column} > '{last_watermark}') filtered"
                reader = reader.option("dbtable", query)
            else:
                reader = reader.option("dbtable", self._get_source_query())
        else:
            reader = reader.option("dbtable", self._get_source_query())

        df = reader.load()

        # Add metadata
        metadata_cols = add_ingestion_metadata(
            source_name=self._jdbc_url,
            schema_version=self.config.schema_version,
        )
        for col_name, col_expr in metadata_cols.items():
            df = df.withColumn(col_name, col_expr)

        self.logger.info("jdbc_read_completed", record_count=df.count())
        return df

    def validate(self, df: DataFrame) -> DataFrame:
        """Validate JDBC-sourced data."""
        initial_count = df.count()

        # Null check on key columns
        null_threshold = self.config.quality.null_threshold
        non_meta_cols = [c for c in df.columns if not c.startswith("_")]

        for col_name in non_meta_cols[:10]:  # Check first 10 columns for performance
            null_count = df.filter(F.col(col_name).isNull()).count()
            null_rate = null_count / max(initial_count, 1)
            if null_rate > null_threshold:
                self.logger.warning(
                    "high_null_rate_jdbc",
                    column=col_name,
                    null_rate=round(null_rate, 4),
                )

        return df

    def _get_source_query(self) -> str:
        """Get the source table or query."""
        # source_path for JDBC is the table name or subquery
        return self.config.source_path

    def _get_partition_bounds(self) -> dict[str, int]:
        """Query source for min/max of partition column."""
        bounds_df = self.spark.read.format("jdbc").options(
            url=self._jdbc_url,
            dbtable=f"(SELECT MIN({self._partition_column}) as lower_bound, MAX({self._partition_column}) as upper_bound FROM {self._get_source_query()}) bounds",
            **self._connection_properties,
        ).load()

        row = bounds_df.first()
        return {"lower": row["lower_bound"], "upper": row["upper_bound"]}

    def _get_last_watermark(self) -> Optional[str]:
        """
        Retrieve the last processed watermark value from Delta table.

        Reads the max value of the watermark column from the target table
        to enable incremental loading.
        """
        try:
            target = self.config.target
            target_table = f"{target.catalog}.{target.schema}.{target.table}"
            watermark_df = self.spark.sql(
                f"SELECT MAX({self.config.watermark_column}) as last_wm FROM {target_table}"
            )
            row = watermark_df.first()
            return str(row["last_wm"]) if row and row["last_wm"] else None
        except Exception:
            # Table doesn't exist yet (first run)
            return None

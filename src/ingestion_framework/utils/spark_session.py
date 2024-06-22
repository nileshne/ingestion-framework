"""Spark session builder with Databricks and Delta Lake configuration."""

from typing import Optional

from pyspark.sql import SparkSession


def get_spark_session(
    app_name: str = "ingestion-framework",
    catalog: str = "novapipeline",
    warehouse_path: Optional[str] = None,
    extra_configs: Optional[dict[str, str]] = None,
) -> SparkSession:
    """
    Create or retrieve a configured SparkSession.

    On Databricks, this returns the existing session with Unity Catalog enabled.
    Locally, it creates a session with Delta Lake support for testing.

    Args:
        app_name: Application name for the Spark UI.
        catalog: Default Unity Catalog to use.
        warehouse_path: Optional warehouse directory path.
        extra_configs: Additional Spark configuration key-value pairs.

    Returns:
        Configured SparkSession instance.
    """
    builder = SparkSession.builder.appName(app_name)

    # Delta Lake configuration
    builder = builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    builder = builder.config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )

    # Unity Catalog
    builder = builder.config("spark.sql.defaultCatalog", catalog)

    # Performance defaults
    builder = builder.config("spark.sql.adaptive.enabled", "true")
    builder = builder.config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    builder = builder.config("spark.sql.shuffle.partitions", "auto")

    if warehouse_path:
        builder = builder.config("spark.sql.warehouse.dir", warehouse_path)

    if extra_configs:
        for key, value in extra_configs.items():
            builder = builder.config(key, value)

    return builder.getOrCreate()

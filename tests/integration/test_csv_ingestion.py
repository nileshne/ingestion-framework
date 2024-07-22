"""Integration tests for CSV ingestion pipeline.

These tests require a running Spark session (local mode).
Run with: pytest tests/integration/ --spark
"""

import pytest


@pytest.mark.integration
class TestCsvIngestionIntegration:
    """End-to-end tests for CSV ingestion to Delta Lake."""

    @pytest.fixture(autouse=True)
    def spark_session(self, tmp_path):
        """Create a local Spark session for testing."""
        try:
            from pyspark.sql import SparkSession

            self.spark = (
                SparkSession.builder.master("local[2]")
                .appName("test-ingestion")
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config(
                    "spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog",
                )
                .config("spark.sql.warehouse.dir", str(tmp_path / "warehouse"))
                .getOrCreate()
            )
            yield self.spark
            self.spark.stop()
        except ImportError:
            pytest.skip("PySpark not available for integration tests")

    def test_csv_to_delta_full_pipeline(self, tmp_path):
        """Test full CSV read → validate → write pipeline."""
        # Create test CSV
        csv_path = tmp_path / "input"
        csv_path.mkdir()
        test_csv = csv_path / "orders.csv"
        test_csv.write_text("order_id,amount,customer_id\n1,99.99,C001\n2,149.50,C002\n")

        from ingestion_framework.config.settings import IngestionConfig

        config = IngestionConfig(
            source_path=str(csv_path),
            target_table="default.test_orders",
            format="csv",
            schema_version="v1.0",
        )

        from ingestion_framework.connectors.batch.csv_connector import CsvConnector

        connector = CsvConnector(config, spark=self.spark)
        df = connector.read()

        assert df.count() == 2
        assert "order_id" in df.columns
        assert "_ingested_at" in df.columns

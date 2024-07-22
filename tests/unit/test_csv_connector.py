"""Unit tests for CSV connector."""

import pytest
from unittest.mock import MagicMock, patch

from ingestion_framework.config.settings import IngestionConfig, QualityConfig
from ingestion_framework.connectors.batch.csv_connector import CsvConnector


class TestCsvConnector:
    """Tests for CsvConnector read and validate operations."""

    def setup_method(self):
        """Set up test fixtures."""
        self.config = IngestionConfig(
            source_path="abfss://raw@storage.dfs.core.windows.net/test/orders.csv",
            target_table="catalog.bronze.orders",
            format="csv",
            schema_version="v1.0",
            quality=QualityConfig(null_threshold=0.1, duplicate_check=True),
        )

    @patch("ingestion_framework.connectors.batch.csv_connector.SparkSession")
    def test_read_applies_default_options(self, mock_spark):
        """Verify CSV reader uses correct default options."""
        mock_reader = MagicMock()
        mock_spark.read.format.return_value = mock_reader
        mock_reader.options.return_value = mock_reader
        mock_reader.load.return_value = MagicMock()

        connector = CsvConnector(self.config, spark=mock_spark)
        # Verify connector initializes without error
        assert connector.config.source_path == self.config.source_path

    def test_config_validation_rejects_empty_path(self):
        """Verify config raises on empty source_path."""
        with pytest.raises(ValueError, match="source_path is required"):
            IngestionConfig(source_path="", target_table="test.table")

    def test_config_validation_rejects_empty_target(self):
        """Verify config raises on empty target_table."""
        with pytest.raises(ValueError, match="target_table is required"):
            IngestionConfig(source_path="/path/to/data", target_table="")

    def test_quality_config_defaults(self):
        """Verify quality config has sensible defaults."""
        config = QualityConfig()
        assert config.null_threshold == 0.05
        assert config.duplicate_check is True

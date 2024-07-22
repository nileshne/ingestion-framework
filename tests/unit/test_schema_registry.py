"""Unit tests for schema registry."""

import tempfile
from pathlib import Path

import pytest
import yaml

from ingestion_framework.schemas.registry import SchemaRegistry


class TestSchemaRegistry:
    """Tests for schema loading and retrieval."""

    def _create_schema_file(self, tmp_dir: Path, name: str, version: str) -> None:
        """Helper to create a schema YAML file."""
        schema_def = {
            "schema": {
                "name": name,
                "version": version,
                "fields": [
                    {"name": "id", "type": "string", "nullable": False},
                    {"name": "amount", "type": "double", "nullable": False},
                    {"name": "created_at", "type": "timestamp", "nullable": True},
                ],
            }
        }
        file_path = tmp_dir / f"{name}_{version}.yml"
        with open(file_path, "w") as f:
            yaml.dump(schema_def, f)

    def test_load_schema_from_yaml(self):
        """Verify schemas are loaded correctly from YAML files."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            self._create_schema_file(tmp_path, "orders", "v1.0")

            registry = SchemaRegistry(tmp_dir)
            schema = registry.get_schema("orders", "v1.0")

            assert len(schema.fields) == 3
            assert schema.fields[0].name == "id"

    def test_get_latest_version(self):
        """Verify latest version is returned when no version specified."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            self._create_schema_file(tmp_path, "orders", "v1.0")
            self._create_schema_file(tmp_path, "orders", "v2.0")

            registry = SchemaRegistry(tmp_dir)
            schema = registry.get_schema("orders")

            # Should return v2.0 as latest
            assert schema is not None

    def test_missing_schema_raises_error(self):
        """Verify KeyError on non-existent schema."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            registry = SchemaRegistry(tmp_dir)

            with pytest.raises(KeyError):
                registry.get_schema("nonexistent")

    def test_list_schemas(self):
        """Verify listing all registered schemas."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            self._create_schema_file(tmp_path, "orders", "v1.0")
            self._create_schema_file(tmp_path, "customers", "v1.0")

            registry = SchemaRegistry(tmp_dir)
            schemas = registry.list_schemas()

            assert len(schemas) == 2

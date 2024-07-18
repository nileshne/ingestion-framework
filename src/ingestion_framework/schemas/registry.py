"""Schema registry for managing and versioning data schemas."""

from pathlib import Path
from typing import Optional

import yaml
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from ingestion_framework.utils.logging import get_logger

logger = get_logger(__name__)

# Type mapping from schema definition strings to PySpark types
_TYPE_MAP = {
    "string": StringType(),
    "integer": IntegerType(),
    "long": LongType(),
    "double": DoubleType(),
    "boolean": BooleanType(),
    "timestamp": TimestampType(),
}


class SchemaRegistry:
    """
    Registry for managing versioned data schemas.

    Loads schema definitions from YAML files and provides
    PySpark StructType instances for use in connectors.

    Schema files follow this format:
    ```yaml
    schema:
      name: customer_orders
      version: v2.1
      fields:
        - name: order_id
          type: string
          nullable: false
        - name: amount
          type: double
          nullable: false
        - name: items
          type: array
          element_type: string
    ```
    """

    def __init__(self, registry_path: str) -> None:
        self._registry_path = Path(registry_path)
        self._schemas: dict[str, dict[str, StructType]] = {}
        self._load_schemas()

    def _load_schemas(self) -> None:
        """Load all schema definitions from the registry directory."""
        if not self._registry_path.exists():
            logger.warning("schema_registry_path_missing", path=str(self._registry_path))
            return

        for schema_file in self._registry_path.glob("**/*.yml"):
            try:
                with open(schema_file) as f:
                    definition = yaml.safe_load(f)

                schema_def = definition.get("schema", {})
                name = schema_def["name"]
                version = schema_def["version"]
                fields = schema_def["fields"]

                struct_type = self._build_struct_type(fields)

                if name not in self._schemas:
                    self._schemas[name] = {}
                self._schemas[name][version] = struct_type

                logger.info("schema_loaded", name=name, version=version)

            except Exception as e:
                logger.error("schema_load_failed", file=str(schema_file), error=str(e))

    def get_schema(self, name: str, version: Optional[str] = None) -> StructType:
        """
        Retrieve a schema by name and optional version.

        If no version specified, returns the latest version.
        """
        if name not in self._schemas:
            raise KeyError(f"Schema '{name}' not found in registry")

        versions = self._schemas[name]

        if version:
            if version not in versions:
                raise KeyError(f"Schema '{name}' version '{version}' not found")
            return versions[version]

        # Return latest version (sorted lexicographically)
        latest = sorted(versions.keys())[-1]
        return versions[latest]

    def list_schemas(self) -> list[dict[str, str]]:
        """List all available schemas with their versions."""
        result = []
        for name, versions in self._schemas.items():
            for version in sorted(versions.keys()):
                result.append({"name": name, "version": version})
        return result

    def _build_struct_type(self, fields: list[dict]) -> StructType:
        """Build a PySpark StructType from field definitions."""
        struct_fields = []

        for field_def in fields:
            field_type = field_def["type"]
            nullable = field_def.get("nullable", True)

            if field_type == "array":
                element_type = _TYPE_MAP.get(field_def.get("element_type", "string"), StringType())
                spark_type = ArrayType(element_type)
            elif field_type == "struct":
                # Recursive struct handling
                sub_fields = field_def.get("fields", [])
                spark_type = self._build_struct_type(sub_fields)
            else:
                spark_type = _TYPE_MAP.get(field_type, StringType())

            struct_fields.append(StructField(field_def["name"], spark_type, nullable))

        return StructType(struct_fields)

"""Source definitions and YAML-based configuration loading."""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import yaml


@dataclass
class SourceDefinition:
    """Defines a data source for ingestion."""

    name: str
    source_type: str  # csv, json, parquet, jdbc, kafka, rest_api
    path: str
    options: dict[str, Any] = field(default_factory=dict)
    schema_path: Optional[str] = None
    watermark_column: Optional[str] = None
    partition_discovery: bool = False
    file_pattern: Optional[str] = None

    @classmethod
    def from_yaml(cls, yaml_path: str) -> "SourceDefinition":
        """Load source definition from a YAML configuration file."""
        path = Path(yaml_path)
        if not path.exists():
            raise FileNotFoundError(f"Source config not found: {yaml_path}")

        with open(path) as f:
            config = yaml.safe_load(f)

        source_config = config.get("source", {})
        return cls(
            name=source_config.get("name", path.stem),
            source_type=source_config["type"],
            path=source_config["path"],
            options=source_config.get("options", {}),
            schema_path=source_config.get("schema_path"),
            watermark_column=source_config.get("watermark_column"),
            partition_discovery=source_config.get("partition_discovery", False),
            file_pattern=source_config.get("file_pattern"),
        )


def load_all_sources(config_dir: str) -> list[SourceDefinition]:
    """Load all source definitions from a directory of YAML files."""
    config_path = Path(config_dir)
    sources = []

    for yaml_file in sorted(config_path.glob("*.yml")):
        try:
            source = SourceDefinition.from_yaml(str(yaml_file))
            sources.append(source)
        except (KeyError, yaml.YAMLError) as e:
            raise ValueError(f"Invalid source config {yaml_file}: {e}") from e

    return sources

# Ingestion Framework

PySpark-based ingestion library for batch and streaming data sources.

## Overview

The Ingestion Framework is a core component of NovaPipeline Technologies' data platform. It provides a unified, configurable interface for ingesting data from diverse sources into Delta Lake tables on Databricks.

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                   Orchestration Layer                     │
│              (Airflow / Databricks Workflows)             │
├─────────────────────────────────────────────────────────┤
│                  Ingestion Framework                      │
│  ┌─────────────┐  ┌──────────────┐  ┌───────────────┐  │
│  │   Batch     │  │  Streaming   │  │    Schema      │  │
│  │ Connectors  │  │  Connectors  │  │   Registry     │  │
│  ├─────────────┤  ├──────────────┤  ├───────────────┤  │
│  │ CSV         │  │ Kafka        │  │ Avro Schemas  │  │
│  │ JSON        │  │ Event Hubs   │  │ JSON Schemas  │  │
│  │ Parquet     │  │              │  │ Versioning    │  │
│  │ JDBC        │  │              │  │               │  │
│  │ REST API    │  │              │  │               │  │
│  └─────────────┘  └──────────────┘  └───────────────┘  │
├─────────────────────────────────────────────────────────┤
│                   Shared Utilities                        │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌────────┐  │
│  │ Logging  │  │  Config  │  │ Metrics  │  │  UDFs  │  │
│  └──────────┘  └──────────┘  └──────────┘  └────────┘  │
├─────────────────────────────────────────────────────────┤
│                Delta Lake / Unity Catalog                 │
└─────────────────────────────────────────────────────────┘
```

## Technologies

- **Runtime**: Databricks Runtime 14.3 LTS
- **Language**: Python 3.10+ / PySpark
- **Storage**: Delta Lake on Azure Data Lake Storage Gen2
- **Catalog**: Unity Catalog
- **Quality**: Great Expectations
- **Streaming**: Kafka, Azure Event Hubs
- **CI/CD**: GitHub Actions, Databricks Asset Bundles

## Project Structure

```
ingestion-framework/
├── src/
│   └── ingestion_framework/
│       ├── __init__.py
│       ├── connectors/
│       │   ├── batch/
│       │   │   ├── csv_connector.py
│       │   │   ├── json_connector.py
│       │   │   ├── parquet_connector.py
│       │   │   ├── jdbc_connector.py
│       │   │   └── rest_api_connector.py
│       │   └── streaming/
│       │       ├── kafka_connector.py
│       │       └── eventhub_connector.py
│       ├── utils/
│       │   ├── spark_session.py
│       │   ├── logging.py
│       │   ├── metrics.py
│       │   └── udfs.py
│       ├── schemas/
│       │   ├── registry.py
│       │   └── validator.py
│       └── config/
│           ├── settings.py
│           └── sources.py
├── tests/
│   ├── unit/
│   └── integration/
├── docs/
│   └── architecture.md
├── pyproject.toml
├── Dockerfile
└── README.md
```

## Quick Start

```python
from ingestion_framework.connectors.batch import CsvConnector
from ingestion_framework.config.settings import IngestionConfig

config = IngestionConfig(
    source_path="abfss://raw@storage.dfs.core.windows.net/orders/",
    target_table="catalog.bronze.customer_orders",
    format="csv",
    schema_version="v2.1"
)

connector = CsvConnector(config)
connector.ingest()
```

## Configuration

All connectors are configured via YAML or Python dataclasses:

```yaml
source:
  type: csv
  path: abfss://raw@datalake.dfs.core.windows.net/invoices/
  options:
    header: true
    delimiter: "|"
    inferSchema: false

target:
  catalog: novapipeline
  schema: bronze
  table: invoices
  mode: append

quality:
  null_threshold: 0.05
  duplicate_check: true
  schema_enforcement: strict
```

## Related

- **Jira Epic**: [NPT - Data Ingestion](https://novapipeline.atlassian.net/browse/NPT)
- **Confluence**: [Ingestion Architecture](https://novapipeline.atlassian.net/wiki/spaces/DE/pages/ingestion-architecture)
- **Depends on**: shared-schema-registry
- **Used by**: etl-core, streaming-pipeline, orchestration-platform

## Contributing

See [CONTRIBUTING.md](docs/CONTRIBUTING.md) for guidelines. All PRs must reference a Jira ticket.

## License

Proprietary - NovaPipeline Technologies

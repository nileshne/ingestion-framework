# Ingestion Framework - Architecture

## Overview

The Ingestion Framework provides a unified library for loading data from heterogeneous sources
into the NovaPipeline Lakehouse (Delta Lake on Databricks). It serves as the foundational
data acquisition layer used by all upstream ETL and analytics pipelines.

## Design Principles

1. **Connector-based extensibility** — Add new sources by implementing `BaseConnector`
2. **Schema-first** — All ingestion uses registered schemas from `shared-schema-registry`
3. **Quality-integrated** — Data quality checks run as part of the ingestion pipeline
4. **Observable** — Structured logging and metrics emitted for every job
5. **Retry-resilient** — Configurable retry with exponential backoff

## Component Architecture

### Connectors

Each connector encapsulates the logic for a specific source type:

| Connector | Source Type | Use Case |
|-----------|------------|----------|
| CsvConnector | File (CSV) | Flat file drops from partners |
| JsonConnector | File (JSON) | API response archives, event logs |
| ParquetConnector | File (Parquet) | Hive table migrations (NPT-110) |
| JdbcConnector | Database | Operational DB extracts |
| KafkaStreamConnector | Streaming | Real-time event ingestion |

### Shared Utilities

- **spark_session.py** — Configured SparkSession factory with Delta + Unity Catalog
- **logging.py** — Structured JSON logging (structlog)
- **metrics.py** — Job metrics collection and emission
- **udfs.py** — Common UDFs (PII masking, key generation, column cleaning)

### Schema Registry Integration

Connectors use the `SchemaRegistry` to:
- Load expected schemas from YAML definitions
- Validate incoming data against contracts
- Support schema evolution (NPT-102)

## Data Flow

```
Source (File/DB/Kafka)
       │
       ▼
┌─────────────┐
│  Connector  │  ← Read with schema enforcement
│   .read()   │
└──────┬──────┘
       │
       ▼
┌─────────────┐
│  Validator  │  ← Quality checks (nulls, dupes, schema)
│ .validate() │
└──────┬──────┘
       │
       ▼
┌─────────────┐
│   Writer    │  ← Delta Lake with partitioning + metadata
│  .write()   │
└──────┬──────┘
       │
       ▼
  Delta Table (Unity Catalog)
```

## Configuration

Jobs are configured via:
1. Python dataclasses (`IngestionConfig`)
2. YAML source definitions (for orchestration-driven loads)
3. Databricks job parameters (runtime overrides)

## Dependencies

- **shared-schema-registry** — Schema definitions and versioning
- **Used by**: etl-core, streaming-pipeline, orchestration-platform

## Key Jira References

- NPT-102: Schema evolution for nested structs
- NPT-104: Exactly-once Kafka ingestion
- NPT-109: Incremental ingestion with watermarks
- NPT-110: Hive to Delta migration
- NPT-112: Late-arriving data handling

## ADR References

- ADR-002: PySpark over Scala for team velocity
- ADR-006: Structured Streaming over batch micro-batching

"""Configuration module for ingestion framework."""

from ingestion_framework.config.settings import IngestionConfig
from ingestion_framework.config.sources import SourceDefinition

__all__ = ["IngestionConfig", "SourceDefinition"]

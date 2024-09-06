"""Kafka streaming connector for real-time ingestion to Delta Lake."""

from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import StringType, StructType

from ingestion_framework.config.settings import IngestionConfig
from ingestion_framework.utils.logging import get_logger
from ingestion_framework.utils.udfs import add_ingestion_metadata

logger = get_logger(__name__)


class KafkaStreamConnector:
    """
    Structured Streaming connector for Kafka to Delta Lake ingestion.

    Supports:
    - Exactly-once semantics via Delta Lake checkpointing
    - JSON/Avro deserialization
    - Watermark-based late data handling
    - Schema enforcement on stream

    Reference: NPT-104 (exactly-once semantics for Kafka ingestion)
    Reference: NPT-112 (late-arriving data handling)
    """

    def __init__(
        self,
        config: IngestionConfig,
        spark: Optional[SparkSession] = None,
        bootstrap_servers: str = "",
        topic: str = "",
        consumer_group: str = "ingestion-framework",
        value_schema: Optional[StructType] = None,
        starting_offsets: str = "latest",
        max_offsets_per_trigger: int = 50000,
        checkpoint_location: Optional[str] = None,
    ) -> None:
        self.config = config
        self.spark = spark or SparkSession.getActiveSession()
        self._bootstrap_servers = bootstrap_servers
        self._topic = topic
        self._consumer_group = consumer_group
        self._value_schema = value_schema
        self._starting_offsets = starting_offsets
        self._max_offsets_per_trigger = max_offsets_per_trigger
        self._checkpoint_location = checkpoint_location or f"/checkpoints/{topic}"
        self.logger = get_logger(
            "KafkaStreamConnector",
            topic=topic,
            target=config.target_table,
        )

    def create_stream(self) -> DataFrame:
        """
        Create a streaming DataFrame from Kafka topic.

        Returns raw stream with key, value (as string), timestamp, and metadata.
        """
        stream_df = (
            self.spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self._bootstrap_servers)
            .option("subscribe", self._topic)
            .option("startingOffsets", self._starting_offsets)
            .option("maxOffsetsPerTrigger", self._max_offsets_per_trigger)
            .option("kafka.group.id", self._consumer_group)
            .option("failOnDataLoss", "false")
            .option("minPartitions", "4")
            .load()
        )

        # Deserialize value column
        stream_df = stream_df.select(
            F.col("key").cast(StringType()).alias("kafka_key"),
            F.col("value").cast(StringType()).alias("raw_value"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )

        self.logger.info("kafka_stream_created", topic=self._topic)
        return stream_df

    def parse_json_stream(self, stream_df: DataFrame) -> DataFrame:
        """Parse JSON values from Kafka stream using provided schema."""
        if not self._value_schema:
            raise ValueError("value_schema is required for JSON parsing")

        parsed_df = stream_df.select(
            F.from_json(F.col("raw_value"), self._value_schema).alias("data"),
            F.col("kafka_timestamp"),
            F.col("kafka_key"),
            F.col("kafka_offset"),
        ).select("data.*", "kafka_timestamp", "kafka_key", "kafka_offset")

        # Apply watermark for late-arriving data
        if self.config.watermark_column:
            parsed_df = parsed_df.withWatermark(
                self.config.watermark_column,
                self.config.watermark_delay,
            )

        # Add ingestion metadata
        metadata_cols = add_ingestion_metadata(
            source_name=f"kafka://{self._topic}",
            schema_version=self.config.schema_version,
        )
        for col_name, col_expr in metadata_cols.items():
            parsed_df = parsed_df.withColumn(col_name, col_expr)

        return parsed_df

    def start_streaming_to_delta(
        self,
        stream_df: DataFrame,
        trigger_interval: str = "30 seconds",
    ) -> StreamingQuery:
        """
        Start streaming write to Delta Lake with exactly-once guarantees.

        Uses Delta Lake checkpointing for fault-tolerant exactly-once processing.
        """
        target = self.config.target
        target_table = f"{target.catalog}.{target.schema}.{target.table}"

        query = (
            stream_df.writeStream.format("delta")
            .outputMode("append")
            .trigger(processingTime=trigger_interval)
            .option("checkpointLocation", self._checkpoint_location)
            .option("mergeSchema", "true")
        )

        if target.partition_columns:
            query = query.partitionBy(*target.partition_columns)

        streaming_query = query.toTable(target_table)

        self.logger.info(
            "streaming_to_delta_started",
            target=target_table,
            trigger=trigger_interval,
            checkpoint=self._checkpoint_location,
        )

        return streaming_query

    def start(self, trigger_interval: str = "30 seconds") -> StreamingQuery:
        """
        Convenience method to create, parse, and start the full streaming pipeline.
        """
        raw_stream = self.create_stream()
        parsed_stream = self.parse_json_stream(raw_stream)
        return self.start_streaming_to_delta(parsed_stream, trigger_interval)

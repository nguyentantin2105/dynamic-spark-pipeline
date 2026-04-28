"""Build 1 Spark Structured Streaming query từ 1 pipeline config.

Flow của 1 pipeline:

    Kafka topic nguồn
         │  readStream
         ▼
    [key, topic, timestamp, value]           ← giữ metadata
         │  processors[0].process
         ▼
    [kafka_key, kafka_topic, kafka_timestamp, ...cột được parse]
         │  processors[1].process
         ▼
    ...
         │  to_json(struct(các cột không phải metadata))
         ▼
    [key, value]   ← value là JSON string
         │  writeStream
         ▼
    Kafka topic đích
"""
from __future__ import annotations

import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, struct, to_json
from pyspark.sql.streaming import StreamingQuery

from src.processors import apply_processor

logger = logging.getLogger(__name__)

METADATA_COLS = ("kafka_key", "kafka_topic", "kafka_timestamp")


def build_query(
    spark: SparkSession,
    pipeline: dict,
    globals_cfg: dict,
) -> StreamingQuery:
    """Tạo và start 1 streaming query từ 1 pipeline dict."""
    name = pipeline["name"]
    source = pipeline["source"]
    sink = pipeline["sink"]
    options = pipeline.get("options", {})

    logger.info("Starting pipeline %s [%s → %s]",
                name, source["topic"], sink["topic"])

    # 1) Đọc Kafka
    df = _read_kafka(spark, source, globals_cfg)

    # 2) Áp dụng processors theo thứ tự trong YAML
    for proc in pipeline.get("processors", []):
        df = apply_processor(df, proc)

    # 3) Gom các cột không phải metadata → JSON value
    output_cols = [c for c in df.columns if c not in METADATA_COLS]
    df = df.withColumn("value", to_json(struct(*output_cols)))

    # 4) Ghi ra Kafka
    checkpoint = f"{globals_cfg['checkpoint_base_dir']}/{name}"
    return (
        df.select(col("kafka_key").alias("key"), "value")
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", globals_cfg["kafka_bootstrap_servers"])
        .option("topic", sink["topic"])
        .option("checkpointLocation", checkpoint)
        .outputMode(sink.get("output_mode", "append"))
        .trigger(processingTime=options.get("trigger_interval", "10 seconds"))
        .queryName(name)
        .start()
    )


def _read_kafka(spark: SparkSession, source: dict, globals_cfg: dict):
    """Đọc Kafka và giữ lại metadata dưới dạng cột."""
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", globals_cfg["kafka_bootstrap_servers"])
        .option("subscribe", source["topic"])
        .option("startingOffsets", source.get("starting_offsets", "latest"))
    )
    if source.get("max_offsets_per_trigger"):
        reader = reader.option(
            "maxOffsetsPerTrigger", source["max_offsets_per_trigger"]
        )
    return (
        reader.load()
        .withColumn("kafka_key", col("key").cast("string"))
        .withColumn("kafka_topic", col("topic"))
        .withColumn("kafka_timestamp", col("timestamp"))
        .select("kafka_key", "kafka_topic", "kafka_timestamp", "value")
    )

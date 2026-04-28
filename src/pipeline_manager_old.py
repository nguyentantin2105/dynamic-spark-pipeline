"""Pipeline Manager — the core engine.

Translates PipelineConfig objects into Spark Structured Streaming
queries and manages their lifecycle (start / stop / restart).
"""
from __future__ import annotations

import logging
from typing import Dict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, to_json, struct

from src.config_loader_old import AppConfig, PipelineConfig
from src.processors_old_pkg.registry_old import ProcessorRegistry

logger = logging.getLogger(__name__)


class PipelineManager:
    def __init__(self, spark: SparkSession):
        self.spark = spark
        # Tracks running queries: pipeline_name -> (query, fingerprint)
        self._active: Dict[str, tuple] = {}

    # ── Public API ───────────────────────────────────────────

    def apply_config(self, config: AppConfig) -> dict:
        """Reconcile desired state (config) with running state.

        Returns a summary dict: {started: [...], stopped: [...], restarted: [...]}.
        """
        desired = {
            p.name: p for p in config.pipelines if p.enabled
        }
        current_names = set(self._active.keys())
        desired_names = set(desired.keys())

        to_start = desired_names - current_names
        to_stop = current_names - desired_names
        to_check = current_names & desired_names

        to_restart = set()
        for name in to_check:
            _, old_fp = self._active[name]
            if desired[name].fingerprint != old_fp:
                to_restart.add(name)

        summary = {"started": [], "stopped": [], "restarted": []}

        # Stop removed / changed pipelines
        for name in to_stop | to_restart:
            self._stop_pipeline(name)
            summary["stopped" if name in to_stop else "restarted"].append(name)

        # Start new / changed pipelines
        for name in to_start | to_restart:
            self._start_pipeline(desired[name], config)
            if name in to_start:
                summary["started"].append(name)

        if any(summary.values()):
            logger.info("Config applied: %s", summary)
        else:
            logger.debug("Config unchanged — nothing to do.")

        return summary

    def status(self) -> dict:
        """Return status of all managed queries."""
        result = {}
        for name, (query, fp) in self._active.items():
            result[name] = {
                "is_active": query.isActive,
                "fingerprint": fp,
                "recent_progress": (
                    query.recentProgress[-1] if query.recentProgress else None
                ),
            }
        return result

    def stop_all(self):
        for name in list(self._active):
            self._stop_pipeline(name)
        logger.info("All pipelines stopped.")

    # ── Internal ─────────────────────────────────────────────

    def _start_pipeline(self, p: PipelineConfig, app_config: AppConfig):
        logger.info("Starting pipeline: %s  [%s → %s]",
                     p.name, p.source.topic, p.sink.topic)

        # 1) Read from Kafka
        reader = (
            self.spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", app_config.kafka_bootstrap_servers)
            .option("subscribe", p.source.topic)
            .option("startingOffsets", p.source.starting_offsets)
        )
        if p.source.max_offsets_per_trigger:
            reader = reader.option(
                "maxOffsetsPerTrigger", p.source.max_offsets_per_trigger
            )
        df = reader.load()

        # Keep Kafka metadata before parsing
        df = (
            df
            .withColumn("kafka_key", col("key").cast("string"))
            .withColumn("kafka_topic", col("topic"))
            .withColumn("kafka_timestamp", col("timestamp"))
            .select("kafka_key", "kafka_topic", "kafka_timestamp", "value")
        )

        # 2) Apply processors in sequence
        for proc_cfg in p.processors:
            processor = ProcessorRegistry.create(proc_cfg.type, proc_cfg.config)
            df = processor.process(df)
            logger.debug("  applied %s", processor)

        # 3) Serialize back to Kafka value
        # Take all columns except kafka metadata as the output JSON
        output_cols = [
            c for c in df.columns
            if c not in ("kafka_key", "kafka_topic", "kafka_timestamp")
        ]
        df_out = df.withColumn("value", to_json(struct(*output_cols)))

        # 4) Write to Kafka
        trigger_interval = p.options.get("trigger_interval", "10 seconds")
        checkpoint = f"{app_config.checkpoint_base_dir}/{p.name}"

        query = (
            df_out
            .select(col("kafka_key").alias("key"), "value")
            .writeStream
            .format("kafka")
            .option("kafka.bootstrap.servers", app_config.kafka_bootstrap_servers)
            .option("topic", p.sink.topic)
            .option("checkpointLocation", checkpoint)
            .outputMode(p.sink.output_mode)
            .trigger(processingTime=trigger_interval)
            .queryName(p.name)
            .start()
        )

        self._active[p.name] = (query, p.fingerprint)
        logger.info("Pipeline started: %s (query id: %s)", p.name, query.id)

    def _stop_pipeline(self, name: str):
        if name not in self._active:
            return
        query, _ = self._active.pop(name)
        try:
            query.stop()
            logger.info("Pipeline stopped: %s", name)
        except Exception:
            logger.exception("Error stopping pipeline %s", name)

"""Dynamic Spark Pipeline — Entry Point.

Single Spark application that manages N streaming queries
driven by a YAML config file. Config changes are picked up
automatically without restarting the app.

Usage:
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
        src/main.py --config config/pipelines.yaml
"""
from __future__ import annotations

import argparse
import logging
import signal
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession

from src.config_loader_old import load_config, config_file_hash
from src.pipeline_manager_old import PipelineManager

# Register all built-in processors on import
import src.processors_old_pkg.builtin_old  # noqa: F401

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("dynamic-pipeline")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--config", default="config/pipelines.yaml",
        help="Path to the pipeline YAML config",
    )
    args = parser.parse_args()
    config_path = Path(args.config)

    # ── Spark session ────────────────────────────────────────
    spark = (
        SparkSession.builder
        .appName("DynamicKafkaPipeline")
        .config("spark.sql.streaming.schemaInference", "true")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # ── Initial config load ──────────────────────────────────
    config = load_config(config_path)
    manager = PipelineManager(spark)

    logger.info(
        "Loaded %d pipelines (%d enabled)",
        len(config.pipelines),
        sum(1 for p in config.pipelines if p.enabled),
    )
    manager.apply_config(config)

    # ── Graceful shutdown ────────────────────────────────────
    shutdown = False

    def _handle_signal(signum, frame):
        nonlocal shutdown
        logger.info("Received signal %s — shutting down…", signum)
        shutdown = True

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    # ── Config watch loop ────────────────────────────────────
    last_hash = config_file_hash(config_path)
    poll_interval = config.config_poll_interval

    logger.info(
        "Entering config watch loop (poll every %ds). "
        "Edit %s to add/remove/modify pipelines.",
        poll_interval, config_path,
    )

    while not shutdown:
        time.sleep(poll_interval)

        try:
            current_hash = config_file_hash(config_path)
            if current_hash != last_hash:
                logger.info("Config change detected — reloading…")
                config = load_config(config_path)
                summary = manager.apply_config(config)
                last_hash = current_hash
                logger.info("Reload complete: %s", summary)
        except Exception:
            logger.exception("Error during config reload — will retry next cycle")

        # Log status periodically
        status = manager.status()
        active = sum(1 for s in status.values() if s["is_active"])
        logger.debug("Active queries: %d/%d", active, len(status))

    # ── Cleanup ──────────────────────────────────────────────
    logger.info("Stopping all pipelines…")
    manager.stop_all()
    spark.stop()
    logger.info("Shutdown complete.")


if __name__ == "__main__":
    main()

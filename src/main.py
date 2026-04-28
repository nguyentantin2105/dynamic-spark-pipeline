"""Entry point — điều phối toàn bộ flow.

Sơ đồ tổng thể:

    ┌──────────────────────────────────────────────────────────┐
    │  main.py                                                 │
    │    1. Tạo SparkSession                                   │
    │    2. load_config(config_dir)  ──►  config.py            │
    │         (đọc global.yaml + pipelines/*.yaml)             │
    │    3. manager.apply(config)                              │
    │          └─►  manager.py  ──►  pipeline.py               │
    │                                 └─► processors.py        │
    │    4. Vòng lặp: mỗi N giây, nếu thư mục đổi → reload     │
    │    5. Bắt SIGTERM → stop_all() → spark.stop()            │
    └──────────────────────────────────────────────────────────┘

Chạy:
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        src/main.py --config config
"""
from __future__ import annotations

import argparse
import logging
import signal
import time
from pathlib import Path

from pyspark.sql import SparkSession

from src.config import dir_hash, load_config
from src.manager import PipelineManager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("pipeline")


def main():
    args = _parse_args()
    config_path = Path(args.config)

    # 1) Spark session
    spark = (
        SparkSession.builder
        .appName("DynamicKafkaPipeline")
        .config("spark.sql.streaming.schemaInference", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 2) Load config + start pipelines
    config = load_config(config_path)
    manager = PipelineManager(spark)
    manager.apply(config)
    logger.info("Booted %d pipeline(s)", len(config["pipelines"]))

    # 3) Watch YAML → reload khi thay đổi
    _watch_loop(config_path, config["global"]["config_poll_interval"], manager)

    # 4) Shutdown sạch
    logger.info("Shutting down…")
    manager.stop_all()
    spark.stop()


def _parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config",
                        help="Đường dẫn thư mục config (chứa global.yaml + pipelines/)")
    return parser.parse_args()


def _watch_loop(config_path: Path, poll_interval: int, manager: PipelineManager):
    """Lặp mỗi `poll_interval` giây. Nếu thư mục config đổi → reload + apply."""
    stop_flag = {"stop": False}

    def handle_signal(signum, _frame):
        logger.info("Signal %s received — stopping watch loop", signum)
        stop_flag["stop"] = True

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    last_hash = dir_hash(config_path)
    logger.info("Watching %s/ (poll every %ds)", config_path, poll_interval)

    while not stop_flag["stop"]:
        time.sleep(poll_interval)
        try:
            current = dir_hash(config_path)
            if current != last_hash:
                logger.info("Config changed — reloading")
                manager.apply(load_config(config_path))
                last_hash = current
        except Exception:
            logger.exception("Reload failed — will retry")


if __name__ == "__main__":
    main()

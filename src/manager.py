"""Quản lý vòng đời các pipeline đang chạy.

`apply(config)` so sánh trạng thái mong muốn (YAML) với trạng thái
hiện tại (các query đang chạy) và thực hiện các hành động sau:

    - pipeline MỚI (có trong YAML, chưa chạy)      → start
    - pipeline BỊ BỎ (đang chạy, không còn YAML)   → stop
    - pipeline CÓ THAY ĐỔI (fingerprint khác)     → restart

Chỉ pipeline bị ảnh hưởng mới restart — các pipeline còn lại chạy
liên tục không gián đoạn.
"""
from __future__ import annotations

import logging
from typing import Dict, Tuple

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery

from src.pipeline import build_query

logger = logging.getLogger(__name__)


class PipelineManager:
    def __init__(self, spark: SparkSession):
        self.spark = spark
        # name → (streaming_query, fingerprint)
        self._active: Dict[str, Tuple[StreamingQuery, str]] = {}

    def apply(self, config: dict) -> dict:
        """Reconcile: YAML (mong muốn) vs đang chạy."""
        globals_cfg = config["global"]
        desired = {
            p["name"]: p for p in config["pipelines"] if p.get("enabled", True)
        }

        running = set(self._active)
        wanted = set(desired)

        to_start = wanted - running
        to_stop = running - wanted
        to_restart = {
            n for n in (running & wanted)
            if desired[n]["fingerprint"] != self._active[n][1]
        }

        for name in to_stop | to_restart:
            self._stop(name)
        for name in to_start | to_restart:
            self._start(desired[name], globals_cfg)

        summary = {
            "started": sorted(to_start),
            "stopped": sorted(to_stop),
            "restarted": sorted(to_restart),
        }
        if any(summary.values()):
            logger.info("Applied: %s", summary)
        return summary

    def stop_all(self):
        for name in list(self._active):
            self._stop(name)

    def status(self) -> dict:
        return {
            name: {"is_active": q.isActive, "fingerprint": fp}
            for name, (q, fp) in self._active.items()
        }

    # ── private ──────────────────────────────────────────────
    def _start(self, pipeline: dict, globals_cfg: dict):
        query = build_query(self.spark, pipeline, globals_cfg)
        self._active[pipeline["name"]] = (query, pipeline["fingerprint"])

    def _stop(self, name: str):
        query, _ = self._active.pop(name)
        try:
            query.stop()
            logger.info("Stopped %s", name)
        except Exception:
            logger.exception("Error stopping %s", name)

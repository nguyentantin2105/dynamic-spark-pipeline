"""Tests for PipelineManager reconciliation logic.

Uses mocks to avoid needing a real Kafka cluster.
"""
from unittest.mock import MagicMock, patch

import pytest

from src.config_loader_old import (
    AppConfig, PipelineConfig, SourceConfig, SinkConfig, ProcessorConfig,
)
from src.pipeline_manager_old import PipelineManager


def _make_config(*pipelines) -> AppConfig:
    return AppConfig(
        kafka_bootstrap_servers="localhost:9092",
        checkpoint_base_dir="/tmp/cp",
        config_poll_interval=5,
        pipelines=list(pipelines),
    )


def _make_pipeline(name, fingerprint="aaa", enabled=True) -> PipelineConfig:
    return PipelineConfig(
        name=name,
        enabled=enabled,
        source=SourceConfig(topic=f"raw.{name}"),
        sink=SinkConfig(topic=f"out.{name}"),
        processors=[],
        options={},
        fingerprint=fingerprint,
    )


class TestReconciliation:
    """Test that apply_config correctly diffs desired vs. running state."""

    def test_start_new_pipelines(self):
        manager = PipelineManager(MagicMock())
        config = _make_config(
            _make_pipeline("a"),
            _make_pipeline("b"),
        )

        with patch.object(manager, "_start_pipeline"):
            summary = manager.apply_config(config)

        assert set(summary["started"]) == {"a", "b"}
        assert summary["stopped"] == []
        assert summary["restarted"] == []

    def test_stop_removed_pipelines(self):
        manager = PipelineManager(MagicMock())
        # Simulate "a" already running
        mock_query = MagicMock()
        mock_query.isActive = True
        manager._active["a"] = (mock_query, "aaa")

        # New config has no pipelines
        config = _make_config()

        with patch.object(manager, "_start_pipeline"):
            summary = manager.apply_config(config)

        assert summary["stopped"] == ["a"]
        mock_query.stop.assert_called_once()

    def test_restart_changed_pipelines(self):
        manager = PipelineManager(MagicMock())
        mock_query = MagicMock()
        mock_query.isActive = True
        manager._active["a"] = (mock_query, "old_fingerprint")

        config = _make_config(
            _make_pipeline("a", fingerprint="new_fingerprint"),
        )

        with patch.object(manager, "_start_pipeline"):
            summary = manager.apply_config(config)

        assert summary["restarted"] == ["a"]
        mock_query.stop.assert_called_once()

    def test_unchanged_pipelines_not_restarted(self):
        manager = PipelineManager(MagicMock())
        mock_query = MagicMock()
        mock_query.isActive = True
        manager._active["a"] = (mock_query, "same_fp")

        config = _make_config(
            _make_pipeline("a", fingerprint="same_fp"),
        )

        with patch.object(manager, "_start_pipeline") as mock_start:
            summary = manager.apply_config(config)

        assert summary == {"started": [], "stopped": [], "restarted": []}
        mock_start.assert_not_called()
        mock_query.stop.assert_not_called()

    def test_disabled_pipelines_ignored(self):
        manager = PipelineManager(MagicMock())
        config = _make_config(
            _make_pipeline("a", enabled=True),
            _make_pipeline("b", enabled=False),
        )

        with patch.object(manager, "_start_pipeline"):
            summary = manager.apply_config(config)

        assert summary["started"] == ["a"]

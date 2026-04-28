"""Load and validate pipeline configuration from YAML."""
from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional

import yaml

logger = logging.getLogger(__name__)


@dataclass
class SourceConfig:
    topic: str
    format: str = "json"
    starting_offsets: str = "latest"
    max_offsets_per_trigger: Optional[int] = None


@dataclass
class SinkConfig:
    topic: str
    format: str = "json"
    output_mode: str = "append"


@dataclass
class ProcessorConfig:
    type: str
    config: dict = field(default_factory=dict)


@dataclass
class PipelineConfig:
    name: str
    enabled: bool
    source: SourceConfig
    sink: SinkConfig
    processors: List[ProcessorConfig]
    options: dict = field(default_factory=dict)
    # Fingerprint of this pipeline's config for change detection
    fingerprint: str = ""


@dataclass
class AppConfig:
    kafka_bootstrap_servers: str
    checkpoint_base_dir: str
    config_poll_interval: int
    pipelines: List[PipelineConfig]


def _fingerprint(data: dict) -> str:
    """Stable hash of a pipeline dict for change detection."""
    raw = yaml.dump(data, sort_keys=True).encode()
    return hashlib.sha256(raw).hexdigest()[:16]


def load_config(path: str | Path) -> AppConfig:
    """Parse pipelines.yaml into typed config objects."""
    path = Path(path)
    with path.open() as f:
        raw = yaml.safe_load(f)

    g = raw.get("global", {})
    pipelines = []

    for p in raw.get("pipelines", []):
        src = p["source"]
        snk = p["sink"]
        pipelines.append(PipelineConfig(
            name=p["name"],
            enabled=p.get("enabled", True),
            source=SourceConfig(
                topic=src["topic"],
                format=src.get("format", "json"),
                starting_offsets=src.get("starting_offsets", "latest"),
                max_offsets_per_trigger=src.get("max_offsets_per_trigger"),
            ),
            sink=SinkConfig(
                topic=snk["topic"],
                format=snk.get("format", "json"),
                output_mode=snk.get("output_mode", "append"),
            ),
            processors=[
                ProcessorConfig(type=pr["type"], config=pr.get("config", {}))
                for pr in p.get("processors", [])
            ],
            options=p.get("options", {}),
            fingerprint=_fingerprint(p),
        ))

    return AppConfig(
        kafka_bootstrap_servers=g.get("kafka_bootstrap_servers", "kafka:9092"),
        checkpoint_base_dir=g.get("checkpoint_base_dir", "/tmp/checkpoints"),
        config_poll_interval=g.get("config_poll_interval", 30),
        pipelines=pipelines,
    )


def config_file_hash(path: str | Path) -> str:
    """Quick hash to detect file-level changes."""
    return hashlib.md5(Path(path).read_bytes()).hexdigest()

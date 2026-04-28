"""Tests for config_loader — no Spark needed."""
import textwrap
import tempfile
from pathlib import Path

import pytest
from src.config_loader_old import load_config, config_file_hash


@pytest.fixture
def sample_yaml(tmp_path):
    content = textwrap.dedent("""\
    global:
      kafka_bootstrap_servers: "localhost:9092"
      checkpoint_base_dir: "/tmp/cp"
      config_poll_interval: 5

    pipelines:
      - name: test-pipeline
        enabled: true
        source:
          topic: raw.test
          format: json
          starting_offsets: earliest
          max_offsets_per_trigger: 500
        processors:
          - type: parse_json
            config:
              schema: "id STRING, value INT"
          - type: filter
            config:
              condition: "value > 10"
        sink:
          topic: out.test
          format: json
        options:
          trigger_interval: "5 seconds"

      - name: disabled-pipeline
        enabled: false
        source:
          topic: raw.nope
        processors: []
        sink:
          topic: out.nope
    """)
    p = tmp_path / "test.yaml"
    p.write_text(content)
    return p


def test_load_config_parses_all_fields(sample_yaml):
    cfg = load_config(sample_yaml)
    assert cfg.kafka_bootstrap_servers == "localhost:9092"
    assert cfg.checkpoint_base_dir == "/tmp/cp"
    assert cfg.config_poll_interval == 5
    assert len(cfg.pipelines) == 2


def test_enabled_filter(sample_yaml):
    cfg = load_config(sample_yaml)
    enabled = [p for p in cfg.pipelines if p.enabled]
    assert len(enabled) == 1
    assert enabled[0].name == "test-pipeline"


def test_processors_parsed(sample_yaml):
    cfg = load_config(sample_yaml)
    p = cfg.pipelines[0]
    assert len(p.processors) == 2
    assert p.processors[0].type == "parse_json"
    assert p.processors[1].config["condition"] == "value > 10"


def test_source_config(sample_yaml):
    cfg = load_config(sample_yaml)
    src = cfg.pipelines[0].source
    assert src.topic == "raw.test"
    assert src.starting_offsets == "earliest"
    assert src.max_offsets_per_trigger == 500


def test_fingerprint_changes_on_edit(sample_yaml):
    cfg1 = load_config(sample_yaml)
    fp1 = cfg1.pipelines[0].fingerprint

    # Modify the file
    text = sample_yaml.read_text().replace("value > 10", "value > 99")
    sample_yaml.write_text(text)

    cfg2 = load_config(sample_yaml)
    fp2 = cfg2.pipelines[0].fingerprint

    assert fp1 != fp2


def test_config_file_hash(sample_yaml):
    h1 = config_file_hash(sample_yaml)
    h2 = config_file_hash(sample_yaml)
    assert h1 == h2

    sample_yaml.write_text(sample_yaml.read_text() + "\n# comment")
    h3 = config_file_hash(sample_yaml)
    assert h1 != h3

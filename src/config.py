"""Đọc config từ thư mục.

Layout:
    config/
      global.yaml                    ← shared settings
      pipelines/
        user-activity-enriched.yaml  ← 1 file = 1 pipeline
        payment-events.yaml
        ...

Convention: tên file (không có .yaml) = tên pipeline. Có thể
override bằng field `name:` trong file. Hai pipeline trùng `name`
sẽ raise error rõ ràng.
"""
from __future__ import annotations

import hashlib
from pathlib import Path

import yaml


def load_config(config_dir: str | Path) -> dict:
    """Đọc cả thư mục config → dict {global, pipelines}."""
    config_dir = Path(config_dir)

    globals_cfg = yaml.safe_load((config_dir / "global.yaml").read_text())
    globals_cfg.setdefault("kafka_bootstrap_servers", "redpanda:9092")
    globals_cfg.setdefault("checkpoint_base_dir", "/tmp/checkpoints")
    globals_cfg.setdefault("config_poll_interval", 30)

    pipelines = []
    seen_names: set[str] = set()
    for f in sorted((config_dir / "pipelines").glob("*.yaml")):
        p = yaml.safe_load(f.read_text()) or {}
        # Tên file = tên pipeline (mặc định). Cho phép override bằng `name:`.
        p.setdefault("name", f.stem)
        p.setdefault("enabled", True)

        if p["name"] in seen_names:
            raise ValueError(
                f"Duplicate pipeline name '{p['name']}' "
                f"(check {f.name})"
            )
        seen_names.add(p["name"])

        p["fingerprint"] = _fingerprint(p)
        pipelines.append(p)

    return {"global": globals_cfg, "pipelines": pipelines}


def _fingerprint(pipeline: dict) -> str:
    """Hash nội dung pipeline — đổi 1 chút là fingerprint đổi."""
    raw = yaml.dump(pipeline, sort_keys=True).encode()
    return hashlib.sha256(raw).hexdigest()[:16]


def dir_hash(config_dir: str | Path) -> str:
    """Hash toàn bộ thư mục config — biết file nào đổi/thêm/xoá."""
    config_dir = Path(config_dir)
    h = hashlib.md5()
    for f in sorted(config_dir.rglob("*.yaml")):
        h.update(str(f.relative_to(config_dir)).encode())
        h.update(b"\0")
        h.update(f.read_bytes())
        h.update(b"\0")
    return h.hexdigest()

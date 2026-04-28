"""Processor registry — maps YAML type names to Processor classes."""
from __future__ import annotations
from typing import Dict, Type
from src.processors_old_pkg.base_old import Processor


class ProcessorRegistry:
    _registry: Dict[str, Type[Processor]] = {}

    @classmethod
    def register(cls, name: str):
        """Decorator to register a processor class under a YAML type name."""
        def decorator(processor_cls: Type[Processor]):
            cls._registry[name] = processor_cls
            return processor_cls
        return decorator

    @classmethod
    def get(cls, name: str) -> Type[Processor]:
        if name not in cls._registry:
            raise ValueError(
                f"Unknown processor type '{name}'. "
                f"Available: {list(cls._registry.keys())}"
            )
        return cls._registry[name]

    @classmethod
    def create(cls, name: str, config: dict) -> Processor:
        return cls.get(name)(config)

    @classmethod
    def available(cls) -> list[str]:
        return list(cls._registry.keys())

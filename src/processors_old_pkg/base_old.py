"""Base processor interface.

Every processor takes a DataFrame and returns a DataFrame.
This maps naturally to Spark's lazy evaluation model — processors
are just DataFrame transformations composed in sequence.
"""
from abc import ABC, abstractmethod
from pyspark.sql import DataFrame


class Processor(ABC):
    """A single transformation step in a pipeline."""

    def __init__(self, config: dict):
        self.config = config or {}

    @abstractmethod
    def process(self, df: DataFrame) -> DataFrame:
        ...

    def __repr__(self):
        return f"{self.__class__.__name__}({self.config})"

"""Tests for processor registry and built-in processors.

Uses a local Spark session (no Kafka needed).
"""
import pytest
from pyspark.sql import SparkSession

# Register built-in processors
import src.processors_old_pkg.builtin_old  # noqa: F401
from src.processors_old_pkg.registry_old import ProcessorRegistry


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("test-processors")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


class TestRegistry:
    def test_known_types(self):
        available = ProcessorRegistry.available()
        assert "parse_json" in available
        assert "filter" in available
        assert "add_fields" in available
        assert "sql_transform" in available

    def test_unknown_type_raises(self):
        with pytest.raises(ValueError, match="Unknown processor"):
            ProcessorRegistry.get("nonexistent_processor")


class TestFilterProcessor:
    def test_filter_rows(self, spark):
        df = spark.createDataFrame(
            [("a", 10), ("b", 20), ("c", 5)],
            ["id", "value"],
        )
        proc = ProcessorRegistry.create("filter", {"condition": "value > 8"})
        result = proc.process(df).collect()
        assert len(result) == 2
        assert {r["id"] for r in result} == {"a", "b"}


class TestAddFieldsProcessor:
    def test_add_literal(self, spark):
        df = spark.createDataFrame([("a",), ("b",)], ["id"])
        proc = ProcessorRegistry.create(
            "add_fields", {"fields": {"tag": "'hello'"}}
        )
        result = proc.process(df)
        assert "tag" in result.columns
        assert result.collect()[0]["tag"] == "hello"


class TestSqlTransformProcessor:
    def test_sql_query(self, spark):
        df = spark.createDataFrame(
            [("a", 100), ("b", 200)], ["id", "amount"]
        )
        proc = ProcessorRegistry.create("sql_transform", {
            "query": "SELECT id, amount * 2 AS doubled FROM __input__"
        })
        result = proc.process(df).collect()
        assert result[0]["doubled"] == 200
        assert result[1]["doubled"] == 400


class TestDropColumnsProcessor:
    def test_drop(self, spark):
        df = spark.createDataFrame([("a", 1, "x")], ["id", "val", "extra"])
        proc = ProcessorRegistry.create("drop_columns", {"columns": ["extra"]})
        result = proc.process(df)
        assert "extra" not in result.columns
        assert "id" in result.columns


class TestRenameColumnsProcessor:
    def test_rename(self, spark):
        df = spark.createDataFrame([("a", 1)], ["old_name", "val"])
        proc = ProcessorRegistry.create(
            "rename_columns", {"mapping": {"old_name": "new_name"}}
        )
        result = proc.process(df)
        assert "new_name" in result.columns
        assert "old_name" not in result.columns


class TestDedupProcessor:
    def test_dedup(self, spark):
        df = spark.createDataFrame(
            [("a", 1), ("a", 1), ("b", 2)], ["id", "val"]
        )
        proc = ProcessorRegistry.create("dedup", {"keys": ["id"]})
        result = proc.process(df).collect()
        assert len(result) == 2

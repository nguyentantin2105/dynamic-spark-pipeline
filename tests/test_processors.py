"""Tests for current functional processors in src/processors.py.

Chạy với pyspark trên host (cần Java).
"""
import pytest
from pyspark.sql import SparkSession

from src.processors import apply_processor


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


def _kafka_like(spark, raw_lines):
    """Tạo DataFrame mô phỏng output của _read_kafka."""
    rows = [(f"k{i}", "raw.test", 0, line) for i, line in enumerate(raw_lines)]
    return spark.createDataFrame(
        rows, ["kafka_key", "kafka_topic", "kafka_timestamp", "value"]
    )


NGINX_PATTERN = (
    r'^(?<addr>\S+) \S+ (?<user>\S+) \[(?<ts>[^\]]+)\] '
    r'"(?<method>\S+) (?<path>\S+) (?<proto>\S+)" '
    r'(?<status>\d{3}) (?<bytes>\d+|-) '
    r'"(?<referer>[^"]*)" "(?<ua>[^"]*)"'
)

GOOD = (
    '192.168.1.1 - alice [27/Apr/2026:10:30:45 +0000] '
    '"GET /api/users HTTP/1.1" 200 1234 '
    '"https://example.com" "Mozilla/5.0"'
)
BAD = "this is not an nginx log line"


class TestParseRegex:
    def test_extracts_named_groups(self, spark):
        df = _kafka_like(spark, [GOOD])
        out = apply_processor(df, {
            "type": "parse_regex",
            "config": {"pattern": NGINX_PATTERN},
        }).collect()
        row = out[0]
        assert row["addr"] == "192.168.1.1"
        assert row["user"] == "alice"
        assert row["method"] == "GET"
        assert row["path"] == "/api/users"
        assert row["status"] == "200"
        assert row["_parse_error"] is None

    def test_keeps_metadata_columns(self, spark):
        df = _kafka_like(spark, [GOOD])
        out = apply_processor(df, {
            "type": "parse_regex",
            "config": {"pattern": NGINX_PATTERN},
        })
        for c in ("kafka_key", "kafka_topic", "kafka_timestamp"):
            assert c in out.columns
        assert "value" not in out.columns

    def test_keep_marks_unmatched_rows(self, spark):
        df = _kafka_like(spark, [GOOD, BAD])
        out = apply_processor(df, {
            "type": "parse_regex",
            "config": {"pattern": NGINX_PATTERN, "on_error": "keep"},
        }).collect()
        errors = {r["_raw"]: r["_parse_error"] for r in out}
        assert errors[GOOD] is None
        assert errors[BAD] == "no_match"

    def test_drop_filters_unmatched_rows(self, spark):
        df = _kafka_like(spark, [GOOD, BAD])
        out = apply_processor(df, {
            "type": "parse_regex",
            "config": {"pattern": NGINX_PATTERN, "on_error": "drop"},
        }).collect()
        assert len(out) == 1
        assert out[0]["addr"] == "192.168.1.1"

    def test_requires_named_groups(self, spark):
        df = _kafka_like(spark, [GOOD])
        with pytest.raises(ValueError, match="named groups"):
            apply_processor(df, {
                "type": "parse_regex",
                "config": {"pattern": r"^(\S+) "},
            })

    def test_rejects_invalid_on_error(self, spark):
        df = _kafka_like(spark, [GOOD])
        with pytest.raises(ValueError, match="on_error"):
            apply_processor(df, {
                "type": "parse_regex",
                "config": {"pattern": NGINX_PATTERN, "on_error": "explode"},
            })

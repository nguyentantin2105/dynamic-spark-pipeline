"""Các processor — mỗi processor là 1 hàm: DataFrame → DataFrame.

Không dùng class/registry/decorator — chỉ 1 dict PROCESSORS ở cuối file
map tên trong YAML sang hàm tương ứng. Muốn thêm processor mới:
    1. Viết hàm `def my_proc(df, cfg): return df.something(...)`
    2. Thêm vào dict PROCESSORS ở cuối file.

Quy ước: sau processor `parse_json`, DataFrame có 3 cột metadata
kafka: kafka_key, kafka_topic, kafka_timestamp. Processor nào
reshape schema phải giữ 3 cột này (hoặc cố tình drop).
"""
import re

from pyspark.sql import DataFrame
from pyspark.sql.functions import broadcast, col, expr, from_json, lit, regexp_extract, when


def parse_json(df: DataFrame, cfg: dict) -> DataFrame:
    """Parse cột `value` (bytes Kafka) thành các cột có kiểu.

    cfg:
        schema: DDL string, vd: "user_id STRING, amount DOUBLE"
    """
    return (
        df
        .withColumn("parsed", from_json(col("value").cast("string"), cfg["schema"]))
        .select("kafka_key", "kafka_topic", "kafka_timestamp", "parsed.*")
    )


_NAMED_GROUP_RE = re.compile(r"\(\?P?<([A-Za-z_]\w*)>")


def parse_regex(df: DataFrame, cfg: dict) -> DataFrame:
    """Parse cột `value` (bytes Kafka) bằng regex có named-group (Java syntax).

    Dùng cho dữ liệu phi cấu trúc: nginx/syslog/app log.

    cfg:
        pattern: regex với named group `(?<name>...)`.
                 Vd nginx combined:
                   ^(?<addr>\\S+) \\S+ (?<user>\\S+) \\[(?<ts>[^\\]]+)\\] ...
        on_error: "keep" (default) | "drop".
                  - keep: thêm cột `_parse_error` = 'no_match' khi không khớp,
                          NULL khi OK. Giữ cột `_raw` chứa value gốc nếu
                          `keep_raw: true` (mặc định).
                  - drop: bỏ luôn dòng không match.
        keep_raw: bool, default True (chỉ áp dụng on_error=keep).
    """
    pattern = cfg["pattern"]
    on_error = cfg.get("on_error", "keep")
    keep_raw = cfg.get("keep_raw", True)

    names = _NAMED_GROUP_RE.findall(pattern)
    if not names:
        raise ValueError(
            "parse_regex requires named groups, e.g. (?<field>...)"
        )
    if on_error not in ("keep", "drop"):
        raise ValueError(f"on_error must be 'keep' or 'drop', got {on_error!r}")

    df = df.withColumn("_raw", col("value").cast("string")).drop("value")
    for i, name in enumerate(names, start=1):
        df = df.withColumn(name, regexp_extract(col("_raw"), pattern, i))

    matched = col("_raw").rlike(pattern)
    if on_error == "drop":
        return df.filter(matched).drop("_raw")

    df = df.withColumn(
        "_parse_error",
        when(matched, lit(None).cast("string")).otherwise(lit("no_match")),
    )
    if not keep_raw:
        df = df.drop("_raw")
    return df


def add_fields(df: DataFrame, cfg: dict) -> DataFrame:
    """Thêm cột bằng biểu thức SQL.

    cfg:
        fields: {ten_cot: "bieu_thuc_sql"}
    """
    for name, expression in cfg["fields"].items():
        df = df.withColumn(name, expr(expression))
    return df


def filter_rows(df: DataFrame, cfg: dict) -> DataFrame:
    """Lọc dòng theo điều kiện SQL.

    cfg:
        condition: "amount > 100 AND status = 'active'"
    """
    return df.filter(cfg["condition"])


def sql_transform(df: DataFrame, cfg: dict) -> DataFrame:
    """Chạy SQL tuỳ ý. Input DataFrame được expose dưới tên `__input__`.

    cfg:
        query: "SELECT *, amount*rate AS v FROM __input__"
    """
    df.createOrReplaceTempView("__input__")
    return df.sparkSession.sql(cfg["query"])


def drop_columns(df: DataFrame, cfg: dict) -> DataFrame:
    """Bỏ cột. cfg: columns: [...]"""
    return df.drop(*cfg["columns"])


def rename_columns(df: DataFrame, cfg: dict) -> DataFrame:
    """Đổi tên cột. cfg: mapping: {old: new}"""
    for old, new in cfg["mapping"].items():
        df = df.withColumnRenamed(old, new)
    return df


def dedup(df: DataFrame, cfg: dict) -> DataFrame:
    """Bỏ duplicate trong micro-batch. cfg: keys: [...]"""
    return df.dropDuplicates(cfg["keys"])


def lookup(df: DataFrame, cfg: dict) -> DataFrame:
    """Join với bảng static (csv/parquet/jdbc). cfg:
        source: csv|parquet|jdbc
        path / jdbc_url + jdbc_table
        join_key: <col>
        select: [<col>, ...]  (tuỳ chọn)
    """
    spark = df.sparkSession
    source = cfg.get("source", "csv")
    join_key = cfg["join_key"]

    if source == "csv":
        lookup_df = spark.read.option("header", True).csv(cfg["path"])
    elif source == "parquet":
        lookup_df = spark.read.parquet(cfg["path"])
    elif source == "jdbc":
        lookup_df = (
            spark.read.format("jdbc")
            .option("url", cfg["jdbc_url"])
            .option("dbtable", cfg["jdbc_table"])
            .options(**cfg.get("jdbc_properties", {}))
            .load()
        )
    else:
        raise ValueError(f"Unsupported lookup source: {source}")

    if cfg.get("select"):
        lookup_df = lookup_df.select(join_key, *cfg["select"])

    return df.join(broadcast(lookup_df), on=join_key, how="left")


# ── Map tên trong YAML → hàm xử lý ───────────────────────────
PROCESSORS = {
    "parse_json":     parse_json,
    "parse_regex":    parse_regex,
    "add_fields":     add_fields,
    "filter":         filter_rows,
    "sql_transform":  sql_transform,
    "drop_columns":   drop_columns,
    "rename_columns": rename_columns,
    "dedup":          dedup,
    "lookup":         lookup,
}


def apply_processor(df: DataFrame, proc: dict) -> DataFrame:
    """Áp dụng 1 processor dựa trên dict {type: ..., config: ...}."""
    name = proc["type"]
    if name not in PROCESSORS:
        raise ValueError(
            f"Unknown processor '{name}'. Available: {list(PROCESSORS)}"
        )
    return PROCESSORS[name](df, proc.get("config", {}))

"""Built-in processors shipped with the framework.

Add new processor types here (or in separate files) and register
them with @ProcessorRegistry.register("type_name").
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, expr, from_json, to_json, struct
from pyspark.sql.types import StructType

from src.processors_old_pkg.base_old import Processor
from src.processors_old_pkg.registry_old import ProcessorRegistry


# ── Parse JSON from Kafka value bytes ────────────────────────
@ProcessorRegistry.register("parse_json")
class ParseJsonProcessor(Processor):
    """Parse the 'value' column (Kafka bytes) into typed columns.

    Config:
        schema: DDL string, e.g. "user_id STRING, amount DOUBLE"
    """
    def process(self, df: DataFrame) -> DataFrame:
        ddl_schema = self.config["schema"]
        spark = df.sparkSession
        schema = StructType.fromDDL(ddl_schema)
        return (
            df
            .withColumn("parsed", from_json(col("value").cast("string"), schema))
            .select("kafka_key", "kafka_topic", "kafka_timestamp", "parsed.*")
        )


# ── Add / overwrite columns using SQL expressions ───────────
@ProcessorRegistry.register("add_fields")
class AddFieldsProcessor(Processor):
    """Add columns defined as Spark SQL expressions.

    Config:
        fields:
          new_col_name: "spark_sql_expression"
    """
    def process(self, df: DataFrame) -> DataFrame:
        for name, expression in self.config["fields"].items():
            df = df.withColumn(name, expr(expression))
        return df


# ── Row-level filter ─────────────────────────────────────────
@ProcessorRegistry.register("filter")
class FilterProcessor(Processor):
    """Keep only rows matching a SQL condition.

    Config:
        condition: "amount > 100 AND status = 'active'"
    """
    def process(self, df: DataFrame) -> DataFrame:
        return df.filter(self.config["condition"])


# ── Arbitrary SQL transform ──────────────────────────────────
@ProcessorRegistry.register("sql_transform")
class SqlTransformProcessor(Processor):
    """Run an arbitrary SQL query — the input DF is available as `__input__`.

    Config:
        query: "SELECT *, amount * rate AS converted FROM __input__"
    """
    def process(self, df: DataFrame) -> DataFrame:
        df.createOrReplaceTempView("__input__")
        return df.sparkSession.sql(self.config["query"])


# ── Drop columns ─────────────────────────────────────────────
@ProcessorRegistry.register("drop_columns")
class DropColumnsProcessor(Processor):
    """Drop specified columns.

    Config:
        columns: ["col_a", "col_b"]
    """
    def process(self, df: DataFrame) -> DataFrame:
        return df.drop(*self.config["columns"])


# ── Rename columns ───────────────────────────────────────────
@ProcessorRegistry.register("rename_columns")
class RenameColumnsProcessor(Processor):
    """Rename columns.

    Config:
        mapping:
          old_name: new_name
    """
    def process(self, df: DataFrame) -> DataFrame:
        for old, new in self.config["mapping"].items():
            df = df.withColumnRenamed(old, new)
        return df


# ── Dedup within micro-batch ─────────────────────────────────
@ProcessorRegistry.register("dedup")
class DedupProcessor(Processor):
    """Drop duplicate rows within a micro-batch.

    Config:
        keys: ["user_id", "txn_id"]  # columns to dedup on
    """
    def process(self, df: DataFrame) -> DataFrame:
        return df.dropDuplicates(self.config["keys"])


# ── Static broadcast lookup / join ───────────────────────────
@ProcessorRegistry.register("lookup")
class LookupProcessor(Processor):
    """Join with a static lookup table (refreshed on config reload).

    Config:
        source: jdbc | csv | parquet
        path: "/data/lookups/merchants.csv"  # or jdbc url
        join_key: merchant_id
        select: ["merchant_name", "category"]
        # For JDBC:
        jdbc_url: "jdbc:postgresql://host/db"
        jdbc_table: "merchants"
        jdbc_properties:
          user: reader
          password: secret
    """
    def process(self, df: DataFrame) -> DataFrame:
        spark = df.sparkSession
        source = self.config.get("source", "csv")
        join_key = self.config["join_key"]

        if source == "csv":
            lookup_df = spark.read.option("header", True).csv(self.config["path"])
        elif source == "parquet":
            lookup_df = spark.read.parquet(self.config["path"])
        elif source == "jdbc":
            lookup_df = (
                spark.read.format("jdbc")
                .option("url", self.config["jdbc_url"])
                .option("dbtable", self.config["jdbc_table"])
                .options(**self.config.get("jdbc_properties", {}))
                .load()
            )
        else:
            raise ValueError(f"Unsupported lookup source: {source}")

        select_cols = self.config.get("select")
        if select_cols:
            lookup_df = lookup_df.select(join_key, *select_cols)

        from pyspark.sql.functions import broadcast
        return df.join(broadcast(lookup_df), on=join_key, how="left")

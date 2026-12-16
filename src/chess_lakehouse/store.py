"""Where tables live: local Parquet folders, or Delta tables in Unity Catalog.

The pipeline only talks to a ``Store``, so the same code runs on a laptop and on
Databricks. Locally each table is a Parquet folder under ``root``. On Databricks
each table is a managed Delta table named ``catalog.schema.table``.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class Store:
    kind: str = "local"  # "local" or "unity_catalog"
    root: str = "lakehouse"
    catalog: str = "chess"
    schema: str = "lichess"

    def __post_init__(self) -> None:
        if self.kind not in {"local", "unity_catalog"}:
            raise ValueError(f"unknown store kind {self.kind!r}")

    @property
    def is_local(self) -> bool:
        return self.kind == "local"

    def location(self, table: str) -> str:
        if self.is_local:
            return f"{self.root}/{table}"
        return f"{self.catalog}.{self.schema}.{table}"

    def exists(self, spark: SparkSession, table: str) -> bool:
        if self.is_local:
            jvm_path = spark._jvm.org.apache.hadoop.fs.Path(self.location(table))
            fs = jvm_path.getFileSystem(spark._jsc.hadoopConfiguration())
            return fs.exists(jvm_path)
        return spark.catalog.tableExists(self.location(table))

    def read(self, spark: SparkSession, table: str) -> DataFrame:
        if self.is_local:
            return spark.read.parquet(self.location(table))
        return spark.read.table(self.location(table))

    def overwrite(self, df: DataFrame, table: str) -> None:
        """Replace the whole table."""
        if self.is_local:
            df.write.mode("overwrite").parquet(self.location(table))
        else:
            (
                df.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .saveAsTable(self.location(table))
            )

    def replace_partition(
        self, df: DataFrame, table: str, column: str, value: str
    ) -> None:
        """Replace only the rows where ``column == value``; keep everything else.

        This is what makes a rerun of one month safe: it swaps that month's rows
        instead of appending a second copy.
        """
        if self.is_local:
            (
                df.write.mode("overwrite")
                .option("partitionOverwriteMode", "dynamic")
                .partitionBy(column)
                .parquet(self.location(table))
            )
        elif not self.exists(df.sparkSession, table):
            df.write.format("delta").partitionBy(column).saveAsTable(
                self.location(table)
            )
        else:
            (
                df.write.format("delta")
                .mode("overwrite")
                .option("replaceWhere", f"{column} = '{value}'")
                .saveAsTable(self.location(table))
            )

    def append(self, df: DataFrame, table: str) -> None:
        if self.is_local:
            df.write.mode("append").parquet(self.location(table))
        else:
            df.write.format("delta").mode("append").saveAsTable(self.location(table))

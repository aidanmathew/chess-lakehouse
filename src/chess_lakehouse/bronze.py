"""Bronze: one row per raw game, exactly as Lichess wrote it, plus lineage."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Games are separated by a blank line followed by the next game's first header.
# Reading with this separator gives Spark one record per game. The separator is
# consumed, so every record after the first in a file needs "[Event " put back.
RECORD_SEPARATOR = "\n\n[Event "


def read_landing(spark: SparkSession, landing_root: str, month: str) -> DataFrame:
    """Read the landed gzip chunks for ``month`` into the bronze shape."""
    value = F.col("value")
    raw = F.when(value.startswith("[Event "), value).otherwise(
        F.concat(F.lit("[Event "), value)
    )
    return (
        spark.read.option("lineSep", RECORD_SEPARATOR)
        .text(f"{landing_root}/{month}")
        .select(
            F.regexp_replace(raw, r"\s+$", "").alias("raw_pgn"),
            F.col("_metadata.file_path").alias("source_file"),
        )
        .where(F.length("raw_pgn") > len("[Event "))
        .withColumn("source_month", F.lit(month))
        .withColumn("ingested_at", F.current_timestamp())
    )

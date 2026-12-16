"""Run the lakehouse: bronze and silver per month, then rebuild gold.

Locally (after landing a month)::

    python -m chess_lakehouse.pipeline --months 2013-01 2013-02

Each month is replaced, never appended, so rerunning a month is safe. Every run
adds one row per month to ``pipeline_runs`` with its row counts and duration.
"""

from __future__ import annotations

import argparse
import time
from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from chess_lakehouse import bronze, gold, silver
from chess_lakehouse.landing import validate_month
from chess_lakehouse.store import Store

# Lichess game IDs are unique, so a month should have almost no duplicates. A
# high rate means game_id parsing broke (for example, the export format changed)
# and de-duplication is collapsing distinct games.
MAX_DUPLICATE_RATE = 0.01


class DataQualityError(RuntimeError):
    pass


@dataclass
class MonthResult:
    month: str
    bronze_rows: int
    silver_rows: int
    quarantined_rows: int
    duplicate_rows: int
    seconds: float


def local_spark(app_name: str = "chess-lakehouse") -> SparkSession:
    """A local Spark session configured like Databricks where it matters."""
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def process_month(
    spark: SparkSession,
    store: Store,
    landing_root: str,
    month: str,
    max_duplicate_rate: float = MAX_DUPLICATE_RATE,
) -> MonthResult:
    validate_month(month)
    started = time.monotonic()

    raw = bronze.read_landing(spark, landing_root, month)
    store.replace_partition(raw, "bronze_games", "source_month", month)
    bronze_month = store.read(spark, "bronze_games").where(
        F.col("source_month") == month
    )

    parsed = silver.parse_games(bronze_month)
    silver_month, quarantine = silver.split_valid(parsed)
    store.replace_partition(silver_month, "silver_games", "source_month", month)
    store.replace_partition(
        quarantine.select(
            "game_id", "reject_reason", "source_file", "source_month", "ingested_at"
        ),
        "silver_quarantine",
        "source_month",
        month,
    )

    bronze_rows = bronze_month.count()
    silver_rows = (
        store.read(spark, "silver_games").where(F.col("source_month") == month).count()
    )
    quarantined = (
        store.read(spark, "silver_quarantine")
        .where(F.col("source_month") == month)
        .count()
    )
    result = MonthResult(
        month=month,
        bronze_rows=bronze_rows,
        silver_rows=silver_rows,
        quarantined_rows=quarantined,
        duplicate_rows=bronze_rows - silver_rows - quarantined,
        seconds=round(time.monotonic() - started, 1),
    )
    if bronze_rows and result.duplicate_rows / bronze_rows > max_duplicate_rate:
        raise DataQualityError(
            f"{month}: {result.duplicate_rows:,} of {bronze_rows:,} games are "
            "duplicates by game_id; check game_id parsing before trusting silver"
        )
    return result


def build_gold(spark: SparkSession, store: Store) -> dict[str, int]:
    """Rebuild every gold table from all of silver. Returns row counts."""
    games = store.read(spark, "silver_games")
    counts = {}
    for name, build in gold.GOLD_TABLES.items():
        store.overwrite(build(games), name)
        counts[name] = store.read(spark, name).count()
    return counts


def record_runs(
    spark: SparkSession, store: Store, results: list[MonthResult]
) -> DataFrame:
    run_at = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [(run_at, *vars(r).values()) for r in results]
    df = spark.createDataFrame(
        rows,
        "run_at timestamp, month string, bronze_rows long, silver_rows long, "
        "quarantined_rows long, duplicate_rows long, seconds double",
    )
    store.append(df, "pipeline_runs")
    return df


def run(
    spark: SparkSession,
    store: Store,
    landing_root: str,
    months: list[str],
    max_duplicate_rate: float = MAX_DUPLICATE_RATE,
) -> tuple[list[MonthResult], dict[str, int]]:
    results = [
        process_month(spark, store, landing_root, m, max_duplicate_rate) for m in months
    ]
    record_runs(spark, store, results)
    return results, build_gold(spark, store)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--months", nargs="+", required=True, help="YYYY-MM ...")
    parser.add_argument("--landing", default="data/landing")
    parser.add_argument("--warehouse", default="lakehouse")
    args = parser.parse_args(argv)

    spark = local_spark()
    results, gold_counts = run(
        spark, Store(kind="local", root=args.warehouse), args.landing, args.months
    )
    for r in results:
        print(
            f"{r.month}: {r.bronze_rows:,} bronze, {r.silver_rows:,} silver, "
            f"{r.quarantined_rows:,} quarantined, {r.duplicate_rows:,} duplicates "
            f"({r.seconds}s)"
        )
    for name, count in gold_counts.items():
        print(f"{name}: {count:,} rows")


if __name__ == "__main__":
    main()

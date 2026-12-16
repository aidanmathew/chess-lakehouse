"""Gold: small aggregate tables that answer specific questions.

Each table is rebuilt from silver in full, so it always matches silver exactly.
Only games with ``include_in_analysis`` (played out, at least one move) count.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

BAND_WIDTH = 200
LOWEST_BAND = 800
HIGHEST_BAND = 2400


def rating_band_floor(rating: Column) -> Column:
    """Lower edge of a 200-point band, clamped to 800 and 2400."""
    floor = F.floor(rating / BAND_WIDTH) * BAND_WIDTH
    return F.least(
        F.greatest(floor, F.lit(LOWEST_BAND - BAND_WIDTH)), F.lit(HIGHEST_BAND)
    )


def rating_band_label(band_floor: Column) -> Column:
    return (
        F.when(band_floor < LOWEST_BAND, F.lit(f"<{LOWEST_BAND}"))
        .when(band_floor >= HIGHEST_BAND, F.lit(f"{HIGHEST_BAND}+"))
        .otherwise(
            F.concat(
                band_floor.cast("int"),
                F.lit("-"),
                (band_floor + BAND_WIDTH - 1).cast("int"),
            )
        )
    )


def _analyzable(silver: DataFrame) -> DataFrame:
    return silver.where("include_in_analysis").withColumn(
        "avg_elo", (F.col("white_elo") + F.col("black_elo")) / 2
    )


def _outcome_metrics() -> list[Column]:
    games = F.count(F.lit(1))
    return [
        games.alias("games"),
        F.sum(F.when(F.col("white_score") == 1.0, 1).otherwise(0)).alias("white_wins"),
        F.sum(F.when(F.col("white_score") == 0.5, 1).otherwise(0)).alias("draws"),
        F.sum(F.when(F.col("white_score") == 0.0, 1).otherwise(0)).alias("black_wins"),
        F.round(F.avg("white_score"), 4).alias("white_score"),
        F.round(F.avg("num_moves"), 1).alias("avg_moves"),
    ]


def opening_stats(silver: DataFrame) -> DataFrame:
    """Results by opening family, speed and the players' average rating band.

    Answers: which openings score best for White at each level?
    """
    band = rating_band_floor(F.col("avg_elo"))
    return (
        _analyzable(silver)
        .where(F.col("opening_family").isNotNull())
        .withColumn("rating_band_floor", band.cast("int"))
        .withColumn("rating_band", rating_band_label(band))
        .groupBy("opening_family", "speed", "rating_band_floor", "rating_band")
        .agg(*_outcome_metrics())
    )


def speed_trends(silver: DataFrame) -> DataFrame:
    """Per month and speed: volume, ratings, and how games end.

    Answers: how has the mix of time controls changed, and how often do games
    end on time?
    """
    return (
        _analyzable(silver)
        .groupBy("source_month", "speed")
        .agg(
            F.count(F.lit(1)).alias("games"),
            F.round(F.avg("avg_elo"), 0).cast("int").alias("avg_rating"),
            F.round(
                F.avg(F.when(F.col("white_score") != 0.5, 1.0).otherwise(0.0)), 4
            ).alias("decisive_rate"),
            F.round(
                F.avg(
                    F.when(F.col("termination") == "Time forfeit", 1.0).otherwise(0.0)
                ),
                4,
            ).alias("time_forfeit_rate"),
            F.round(F.avg("num_moves"), 1).alias("avg_moves"),
        )
    )


def rating_gap(silver: DataFrame) -> DataFrame:
    """White's actual score against the score the Elo formula expects.

    Groups games by rating difference (White minus Black, in 100-point steps,
    capped at +/-800). Answers: are ratings as predictive in bullet as in
    classical?
    """
    diff = F.col("white_elo") - F.col("black_elo")
    bucket = F.least(F.greatest(F.round(diff / 100) * 100, F.lit(-800)), F.lit(800))
    expected = 1 / (1 + F.pow(F.lit(10.0), -diff / 400))
    return (
        _analyzable(silver)
        .withColumn("rating_diff_bucket", bucket.cast("int"))
        .withColumn("expected_score", expected)
        .groupBy("speed", "rating_diff_bucket")
        .agg(
            F.count(F.lit(1)).alias("games"),
            F.round(F.avg("white_score"), 4).alias("actual_white_score"),
            F.round(F.avg("expected_score"), 4).alias("expected_white_score"),
        )
    )


GOLD_TABLES = {
    "gold_opening_stats": opening_stats,
    "gold_speed_trends": speed_trends,
    "gold_rating_gap": rating_gap,
}

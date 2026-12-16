"""Silver: typed, validated, de-duplicated games.

Every field is parsed defensively, so one bad value becomes a null instead of
failing the job. This matters on Databricks, which runs with ANSI SQL mode on:
there a plain ``cast`` of ``"?"`` to int raises an error instead of returning
null, and old Lichess games use ``"?"`` for unknown ratings. Rows missing a
field the analysis depends on go to a quarantine table with the reason, not
silently dropped.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Lichess's own rule for naming a time control: estimated game length in seconds
# is base + 40 * increment. https://lichess.org/faq#time-controls
SPEED_LIMITS = [
    (29, "ultrabullet"),
    (179, "bullet"),
    (479, "blitz"),
    (1499, "rapid"),
]

# Games that were played out. "Abandoned" means a player never moved and
# "Rules infraction" means the result was assigned by moderators.
ANALYZABLE_TERMINATIONS = ["Normal", "Time forfeit"]


def header(name: str) -> Column:
    """Value of a PGN header such as ``[WhiteElo "1500"]``.

    Null when the header is absent, empty, or ``"?"``, which PGN uses for
    "unknown".
    """
    pattern = rf'(?m)^\[{name} "([^"]*)"\]'
    value = F.regexp_extract("raw_pgn", pattern, 1)
    return F.when(~value.isin("", "?"), value)


def to_int(column: Column) -> Column:
    """Integer value, or null for anything that is not a plain integer.

    The regex guard comes first, so the cast never sees text it would reject.
    Nine digits at most keeps it inside the int range.
    """
    return F.when(column.rlike(r"^[+-]?\d{1,9}$"), column.cast("int"))


def speed_from_time_control(base: Column, increment: Column) -> Column:
    estimated = base + 40 * increment
    expr = F.when(base.isNull(), F.lit("correspondence"))
    for limit, name in SPEED_LIMITS:
        expr = expr.when(estimated <= limit, F.lit(name))
    return expr.otherwise(F.lit("classical"))


def parse_games(bronze: DataFrame) -> DataFrame:
    """Turn raw PGN text into typed columns. Keeps every input row."""
    time_control = header("TimeControl")
    tc_parts = F.split(time_control, r"\+")
    base = to_int(F.get(tc_parts, 0))
    increment = to_int(F.get(tc_parts, 1))  # absent for "-"

    moves = F.regexp_replace("raw_pgn", r"(?m)^\[.*\]\s*$", "")
    moves_without_comments = F.regexp_replace(moves, r"\{[^}]*\}", "")
    move_numbers = F.expr(
        "transform(regexp_extract_all(_moves, '(\\\\d{1,4})\\\\.', 1), n -> int(n))"
    )

    result = header("Result")
    opening = header("Opening")

    parsed = (
        bronze.withColumn("_moves", moves_without_comments)
        .withColumn("_utc", F.concat_ws(" ", header("UTCDate"), header("UTCTime")))
        .select(
            # Older exports link to lichess.org/<id>, newer ones to
            # lichess.org/game/<id>.
            F.regexp_extract(
                header("Site"), r"lichess\.org/(?:game/)?([A-Za-z0-9]+)/?$", 1
            ).alias("game_id"),
            header("Event").alias("event"),
            F.lower(F.regexp_extract(header("Event"), r"^Rated (\w+)", 1)).alias(
                "event_speed"
            ),
            header("Event").startswith("Rated").alias("rated"),
            header("White").alias("white_player"),
            header("Black").alias("black_player"),
            to_int(header("WhiteElo")).alias("white_elo"),
            to_int(header("BlackElo")).alias("black_elo"),
            to_int(header("WhiteRatingDiff")).alias("white_rating_diff"),
            to_int(header("BlackRatingDiff")).alias("black_rating_diff"),
            result.alias("result"),
            F.when(result == "1-0", 1.0)
            .when(result == "0-1", 0.0)
            .when(result == "1/2-1/2", 0.5)
            .alias("white_score"),
            F.expr("try_to_timestamp(_utc, 'yyyy.MM.dd HH:mm:ss')").alias("played_at"),
            header("ECO").alias("eco"),
            opening.alias("opening"),
            # "Philidor Defense #3: ..." belongs to the "Philidor Defense" family.
            F.regexp_replace(
                F.trim(F.split(opening, ":").getItem(0)), r"\s*#\d+$", ""
            ).alias("opening_family"),
            time_control.alias("time_control"),
            base.alias("base_seconds"),
            increment.alias("increment_seconds"),
            F.when(
                time_control.isNotNull(), speed_from_time_control(base, increment)
            ).alias("speed"),
            header("Termination").alias("termination"),
            F.coalesce(F.array_max(move_numbers), F.lit(0)).alias("num_moves"),
            F.col("raw_pgn").contains("[%clk").alias("has_clock"),
            F.col("raw_pgn").contains("[%eval").alias("has_eval"),
            "source_month",
            "source_file",
            "ingested_at",
        )
    )
    return parsed.withColumn(
        "include_in_analysis",
        F.col("termination").isin(ANALYZABLE_TERMINATIONS) & (F.col("num_moves") > 0),
    )


# Fields every silver row must have. Checked in this order; the first failure
# becomes the row's reject reason.
REQUIRED_FIELDS = [
    "game_id",
    "white_score",
    "played_at",
    "white_elo",
    "black_elo",
    "speed",
]


def reject_reason() -> Column:
    """First failed check, e.g. ``missing_white_elo``; null when the row is valid."""
    expr = None
    for name in REQUIRED_FIELDS:
        value = F.col(name)
        failed = value.isNull() | (value.cast("string") == "")
        reason = F.lit(f"missing_{name}")
        expr = F.when(failed, reason) if expr is None else expr.when(failed, reason)
    return expr


def split_valid(parsed: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return ``(silver, quarantine)``. Silver keeps one row per ``game_id``."""
    flagged = parsed.withColumn("reject_reason", reject_reason())
    quarantine = flagged.where(F.col("reject_reason").isNotNull())
    silver = (
        flagged.where(F.col("reject_reason").isNull())
        .drop("reject_reason")
        .dropDuplicates(["game_id"])
    )
    return silver, quarantine

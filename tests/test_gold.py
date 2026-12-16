from pyspark.sql import functions as F

from chess_lakehouse import gold


def bands(spark, ratings):
    df = spark.createDataFrame([(r,) for r in ratings], "r double")
    floor = gold.rating_band_floor(F.col("r"))
    return [
        (row.floor, row.label)
        for row in df.select(
            floor.cast("int").alias("floor"),
            gold.rating_band_label(floor).alias("label"),
        ).collect()
    ]


def test_rating_bands_are_clamped_and_labelled(spark):
    assert bands(spark, [650.0, 1450.0, 1599.5, 2950.0]) == [
        (600, "<800"),
        (1400, "1400-1599"),
        (1400, "1400-1599"),
        (2400, "2400+"),
    ]


def test_rating_gap_expected_score_is_half_for_equal_ratings(spark):
    games = spark.createDataFrame(
        [(1500, 1500, 1.0, "blitz"), (1500, 1500, 0.0, "blitz")],
        "white_elo int, black_elo int, white_score double, speed string",
    ).withColumns({"include_in_analysis": F.lit(True), "num_moves": F.lit(30)})
    row = gold.rating_gap(games).collect()[0]
    assert (row.rating_diff_bucket, row.games) == (0, 2)
    assert row.expected_white_score == 0.5
    assert row.actual_white_score == 0.5

import pytest
from pyspark.sql import functions as F

from chess_lakehouse import bronze, pipeline, silver
from chess_lakehouse.landing import land_month
from chess_lakehouse.store import Store

MONTH = "2013-01"


@pytest.fixture
def landed(tmp_path, sample_pgn):
    root = tmp_path / "landing"
    land_month(MONTH, root, source=sample_pgn, chunk_size=3)
    return str(root)


@pytest.fixture
def parsed(spark, landed):
    rows = silver.parse_games(bronze.read_landing(spark, landed, MONTH)).collect()
    return {r.game_id: r for r in rows if r.game_id}


def test_bronze_has_one_row_per_game_with_headers_restored(spark, landed):
    raw = bronze.read_landing(spark, landed, MONTH)
    assert raw.count() == 8
    assert raw.where(~F.col("raw_pgn").startswith('[Event "')).count() == 0


def test_game_id_handles_old_and_new_site_urls(parsed):
    assert {"j1dkb5dw", "IfpLcmIp"} <= parsed.keys()


def test_typed_fields(parsed):
    game = parsed["j1dkb5dw"]
    assert (game.white_elo, game.black_elo) == (1639, 1403)
    assert game.white_rating_diff == 5
    assert game.white_score == 1.0
    assert game.opening_family == "French Defense"
    assert parsed["corr0001"].opening_family == "Polish Opening"
    assert game.num_moves == 13
    assert str(game.played_at) == "2012-12-31 23:01:03"


def test_speed_uses_lichess_formula_not_event_label(parsed):
    # Lichess called 600+8 "Classical" in 2013; 600 + 40 * 8 = 920s is rapid today.
    assert parsed["j1dkb5dw"].event_speed == "classical"
    assert parsed["j1dkb5dw"].speed == "rapid"
    assert parsed["opC4TFOr"].speed == "blitz"
    assert parsed["unrated1"].speed == "bullet"
    assert parsed["corr0001"].speed == "correspondence"
    assert parsed["corr0001"].increment_seconds is None


def test_move_count_ignores_eval_and_clock_comments(spark, landed):
    rows = (
        silver.parse_games(bronze.read_landing(spark, landed, MONTH))
        .where("game_id = 'opC4TFOr'")
        .collect()
    )
    annotated = [r for r in rows if r.has_eval]
    assert len(annotated) == 1 and annotated[0].has_clock
    # That copy has an eval of 45.5, which must not count as move 45.
    assert [r.num_moves for r in rows] == [2, 2]


def test_unknown_rating_becomes_null_under_ansi_mode(parsed):
    assert parsed["unrated1"].white_elo is None


def test_abandoned_games_are_kept_but_excluded_from_analysis(parsed):
    assert parsed["abandon1"].include_in_analysis is False
    assert parsed["abandon1"].num_moves == 0
    # PGN's "?" means unknown, so it becomes null rather than an opening name.
    assert parsed["abandon1"].opening_family is None
    assert parsed["j1dkb5dw"].include_in_analysis is True


def test_split_valid_quarantines_with_reason_and_deduplicates(spark, landed):
    parsed_df = silver.parse_games(bronze.read_landing(spark, landed, MONTH))
    good, bad = silver.split_valid(parsed_df)
    reasons = {r.game_id: r.reject_reason for r in bad.collect()}
    assert reasons == {
        "unrated1": "missing_white_elo",
        "ongoing1": "missing_white_score",
    }
    # 8 games: 2 quarantined, and opC4TFOr appears twice.
    assert good.count() == 5


def test_full_run_is_idempotent_and_builds_gold(spark, landed, tmp_path):
    store = Store(kind="local", root=str(tmp_path / "lakehouse"))
    for _ in range(2):
        # The sample has 1 duplicate in 8 games, far above the production limit.
        results, gold_counts = pipeline.run(
            spark, store, landed, [MONTH], max_duplicate_rate=0.2
        )
    result = results[0]
    assert (result.bronze_rows, result.silver_rows) == (8, 5)
    assert (result.quarantined_rows, result.duplicate_rows) == (2, 1)
    # Rerunning the month replaced its rows instead of adding a second copy.
    assert store.read(spark, "silver_games").count() == 5
    assert store.read(spark, "pipeline_runs").count() == 2
    assert all(count > 0 for count in gold_counts.values())

    trends = {r.speed: r for r in store.read(spark, "gold_speed_trends").collect()}
    # The abandoned blitz game is excluded; one blitz game remains.
    assert trends["blitz"].games == 1
    assert trends["blitz"].time_forfeit_rate == 1.0


def test_duplicate_guard_stops_the_run(spark, landed, tmp_path):
    store = Store(kind="local", root=str(tmp_path / "lakehouse"))
    # 1 duplicate in 8 games is above the default 1% limit.
    with pytest.raises(pipeline.DataQualityError, match="1 of 8 games"):
        pipeline.process_month(spark, store, landed, MONTH)


def test_site_export_writes_one_file_per_gold_table(spark, landed, tmp_path):
    import json

    from chess_lakehouse import site_export

    store = Store(kind="local", root=str(tmp_path / "lakehouse"))
    pipeline.run(spark, store, landed, [MONTH], max_duplicate_rate=0.2)
    out = tmp_path / "site"
    site_export.export(spark, store, out)

    assert sorted(p.name for p in out.iterdir()) == [
        "gold_opening_stats.parquet",
        "gold_rating_gap.parquet",
        "gold_speed_trends.parquet",
        "gold_tables.json",
        "manifest.json",
    ]
    manifest = json.loads((out / "manifest.json").read_text())
    assert manifest["months"] == [MONTH]
    # 5 valid games, minus the abandoned one.
    assert manifest["analyzed_games"] == 4
    exported = spark.read.parquet(str(out / "gold_opening_stats.parquet"))
    assert "white_player" not in exported.columns

    bundle = json.loads((out / "gold_tables.json").read_text())
    trends = bundle["tables"]["gold_speed_trends"]
    assert (
        len(trends["rows"])
        == exported.sparkSession.read.parquet(
            str(out / "gold_speed_trends.parquet")
        ).count()
    )
    assert all(len(row) == len(trends["columns"]) for row in trends["rows"])
    assert bundle["manifest"]["analyzed_games"] == 4

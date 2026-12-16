import gzip

import pytest

from chess_lakehouse.landing import iter_games, land_month, validate_month, write_chunks


def test_iter_games_splits_on_event_header_not_blank_lines(sample_pgn):
    games = list(iter_games(sample_pgn.open()))
    assert len(games) == 8
    # A game keeps both its headers and its moves across the inner blank line.
    assert games[0].startswith('[Event "Rated Classical game"]')
    assert "13. Qe8# 1-0" in games[0]


def test_write_chunks_rotates_files_and_respects_max_games(tmp_path, sample_pgn):
    games = iter_games(sample_pgn.open())
    written = write_chunks(games, tmp_path / "out", chunk_size=3, max_games=7)
    assert written == 7
    parts = sorted((tmp_path / "out").glob("part-*.pgn.gz"))
    assert [p.name for p in parts] == [
        "part-00000.pgn.gz",
        "part-00001.pgn.gz",
        "part-00002.pgn.gz",
    ]
    assert gzip.open(parts[0], "rt").read().count("[Event ") == 3


def test_land_month_replaces_previous_chunks(tmp_path, sample_pgn):
    land_month("2013-01", tmp_path, source=sample_pgn, chunk_size=2)
    land_month("2013-01", tmp_path, source=sample_pgn, chunk_size=100)
    assert len(list((tmp_path / "2013-01").iterdir())) == 1


@pytest.mark.parametrize("bad", ["2013-1", "2013-13", "13-01", "2013-01; rm"])
def test_validate_month_rejects_bad_input(bad):
    with pytest.raises(ValueError):
        validate_month(bad)

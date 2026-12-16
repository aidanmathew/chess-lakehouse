from pathlib import Path

import pytest

from chess_lakehouse.pipeline import local_spark

DATA = Path(__file__).parent / "data"


@pytest.fixture(scope="session")
def spark():
    session = local_spark("chess-lakehouse-tests")
    yield session
    session.stop()


@pytest.fixture
def sample_pgn() -> Path:
    return DATA / "sample.pgn"

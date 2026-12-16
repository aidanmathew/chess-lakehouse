"""Landing: stream a monthly Lichess dump into gzip chunks Spark can read.

Lichess publishes each month as one large ``.pgn.zst`` file. Spark cannot split a
zstd stream, so this step decompresses it once, as a stream, and rewrites it as
gzip files of ``chunk_size`` games each. Every chunk is read by its own Spark
task in the bronze step. Nothing is held in memory beyond one game.

Run from the command line::

    python -m chess_lakehouse.landing --month 2013-01 --out data/landing
    python -m chess_lakehouse.landing --month 2025-11 --max-games 250000 \\
        --out data/landing
"""

from __future__ import annotations

import argparse
import gzip
import io
import re
import shutil
import urllib.request
from collections.abc import Iterable, Iterator
from pathlib import Path

import zstandard

LICHESS_URL = (
    "https://database.lichess.org/standard/lichess_db_standard_rated_{month}.pgn.zst"
)
MONTH_PATTERN = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def validate_month(month: str) -> str:
    if not MONTH_PATTERN.match(month):
        raise ValueError(f"month must look like YYYY-MM, got {month!r}")
    return month


def iter_games(lines: Iterable[str]) -> Iterator[str]:
    """Group PGN lines into one string per game.

    A game starts at its ``[Event`` header. Its headers and its moves are
    separated by a blank line, so a blank line alone does not end a game.
    """
    game: list[str] = []
    for line in lines:
        if line.startswith("[Event ") and game:
            yield "".join(game).strip() + "\n"
            game = []
        if game or line.strip():
            game.append(line)
    if game:
        yield "".join(game).strip() + "\n"


def write_chunks(
    games: Iterable[str],
    out_dir: Path,
    chunk_size: int = 100_000,
    max_games: int | None = None,
) -> int:
    """Write games to ``part-NNNNN.pgn.gz`` files, ``chunk_size`` games per file.

    Any existing chunks in ``out_dir`` are removed first, so a rerun replaces the
    month instead of adding to it. Returns the number of games written.
    """
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)

    written = 0
    part = 0
    handle = None
    try:
        for game in games:
            if max_games is not None and written >= max_games:
                break
            if written % chunk_size == 0:
                if handle:
                    handle.close()
                path = out_dir / f"part-{part:05d}.pgn.gz"
                handle = gzip.open(path, "wt", encoding="utf-8", compresslevel=5)
                part += 1
            else:
                handle.write("\n")
            handle.write(game)
            written += 1
    finally:
        if handle:
            handle.close()
    return written


def open_lichess_month(month: str) -> io.TextIOBase:
    """Open the month's dump over HTTPS as a decompressed text stream."""
    url = LICHESS_URL.format(month=validate_month(month))
    response = urllib.request.urlopen(url)  # noqa: S310 - fixed https host
    reader = zstandard.ZstdDecompressor().stream_reader(response)
    return io.TextIOWrapper(reader, encoding="utf-8")


def open_local_file(path: Path) -> io.TextIOBase:
    """Open a ``.pgn.zst``, ``.pgn.gz`` or plain ``.pgn`` file as text."""
    if path.suffix == ".zst":
        reader = zstandard.ZstdDecompressor().stream_reader(path.open("rb"))
        return io.TextIOWrapper(reader, encoding="utf-8")
    if path.suffix == ".gz":
        return gzip.open(path, "rt", encoding="utf-8")
    return path.open(encoding="utf-8")


def land_month(
    month: str,
    out_root: Path,
    source: Path | None = None,
    chunk_size: int = 100_000,
    max_games: int | None = None,
) -> int:
    """Land one month under ``out_root/<month>/``. Returns games written."""
    validate_month(month)
    stream = open_local_file(source) if source else open_lichess_month(month)
    with stream:
        return write_chunks(iter_games(stream), out_root / month, chunk_size, max_games)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--month", required=True, help="YYYY-MM")
    parser.add_argument("--out", type=Path, default=Path("data/landing"))
    parser.add_argument(
        "--source", type=Path, help="local .pgn/.pgn.gz/.pgn.zst instead of download"
    )
    parser.add_argument("--chunk-size", type=int, default=100_000)
    parser.add_argument(
        "--max-games",
        type=int,
        help="stop after this many games (the start of the month, not a random sample)",
    )
    args = parser.parse_args(argv)
    count = land_month(
        args.month, args.out, args.source, args.chunk_size, args.max_games
    )
    print(f"Landed {count:,} games for {args.month} in {args.out / args.month}")


if __name__ == "__main__":
    main()

"""Export the gold tables as small Parquet files for a website.

Each gold table becomes one ``<table>.parquet`` file, plus ``manifest.json``
describing what the data covers. ``gold_tables.json`` holds all three tables in
one compact file (column names once, then rows as arrays), which a web page can
load into an in-browser SQL engine. Gold tables hold only aggregates, never player
names, so the export is safe to publish.

    python -m chess_lakehouse.site_export --out site_extract
"""

from __future__ import annotations

import argparse
import json
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from chess_lakehouse.gold import GOLD_TABLES
from chess_lakehouse.store import Store


def write_single_parquet(df, target: Path) -> None:
    """Write ``df`` as exactly one Parquet file at ``target``."""
    with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
        df.coalesce(1).write.mode("overwrite").parquet(tmp + "/out")
        (part,) = Path(tmp, "out").glob("part-*.parquet")
        shutil.move(str(part), target)


def export(spark: SparkSession, store: Store, out_dir: Path) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    tables = {}
    table_data = {}
    for name in GOLD_TABLES:
        df = store.read(spark, name)
        write_single_parquet(df, out_dir / f"{name}.parquet")
        rows = [list(row) for row in df.collect()]
        tables[name] = {"rows": len(rows), "columns": df.columns}
        table_data[name] = {"columns": df.columns, "rows": rows}

    trends = store.read(spark, "gold_speed_trends")
    months = [
        row.source_month
        for row in trends.select("source_month")
        .distinct()
        .orderBy("source_month")
        .collect()
    ]
    games = trends.agg(F.sum("games")).first()[0] or 0
    manifest = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source": "Lichess open database (CC0), https://database.lichess.org",
        "months": months,
        "analyzed_games": int(games),
        "tables": tables,
    }
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    summary = {k: v for k, v in manifest.items() if k != "tables"}
    (out_dir / "gold_tables.json").write_text(
        json.dumps({"manifest": summary, "tables": table_data}, separators=(",", ":"))
    )
    return manifest


def main(argv: list[str] | None = None) -> None:
    from chess_lakehouse.pipeline import local_spark

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--warehouse", default="lakehouse")
    parser.add_argument("--out", type=Path, default=Path("site_extract"))
    args = parser.parse_args(argv)
    manifest = export(local_spark(), Store(kind="local", root=args.warehouse), args.out)
    print(json.dumps({k: v for k, v in manifest.items() if k != "tables"}, indent=2))


if __name__ == "__main__":
    main()

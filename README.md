# chess-lakehouse

A medallion lakehouse for the [Lichess open database](https://database.lichess.org):
every rated game played on Lichess, published monthly under CC0. Built with PySpark
for Databricks and Unity Catalog, and runs on a laptop with the same code. Verified
on Databricks Free Edition.

The current build processes **2.9 million games from 15 months (2013 to 2026) in
about 9 minutes on a 4-core machine**, with automated data-quality checks that have
already caught one silent upstream format change.

## What it answers

From the current build: the first 200,000 games of each January from 2013 to 2026
(all 121,332 games for January 2013), plus November 2026.

**Bullet took over from rapid.** Bullet grew from 27% of games in 2013 to 38% in
2026, while rapid fell from 32% to 14% and classical from 2% to 0.5%.

| January | Bullet | Blitz | Rapid | Classical |
| ------- | -----: | ----: | ----: | --------: |
| 2013    |    27% |   38% |   32% |        2% |
| 2018    |    28% |   50% |   18% |        3% |
| 2022    |    38% |   47% |   13% |        1% |
| 2026    |    38% |   46% |   14% |      0.5% |

**The clock decides fast chess.** 54% of bullet games and 80% of ultrabullet games
end on time, against 13% of classical games.

**Upsets are more common than the rating formula predicts.** A player rated 300
points below their opponent scores about 0.23 at every speed, where the Elo formula
expects 0.16. Lichess rates players with Glicko-2, so the Elo curve is a benchmark
here, not Lichess's own prediction.

| Speed     | White's score as 300-point underdog | Elo expects | As 300-point favourite | Elo expects |
| --------- | ----------------------------------: | ----------: | ---------------------: | ----------: |
| Bullet    |                                0.21 |        0.16 |                   0.81 |        0.84 |
| Blitz     |                                0.23 |        0.16 |                   0.80 |        0.84 |
| Rapid     |                                0.23 |        0.16 |                   0.79 |        0.84 |
| Classical |                                0.23 |        0.16 |                   0.77 |        0.84 |

Sampling note: the first 200,000 games of a recent month cover only its first few
hours, so recent months over-represent players for whom that is evening or night.
Run full months (see below) to remove that bias.

## Architecture

```mermaid
flowchart LR
    A[Lichess monthly dump<br/>.pgn.zst] -->|landing.py<br/>stream + re-chunk| B[Landing volume<br/>gzip chunks]
    B -->|bronze.py| C[(bronze_games<br/>raw PGN + lineage)]
    C -->|silver.py<br/>parse + validate| D[(silver_games)]
    C -->|failed checks| Q[(silver_quarantine)]
    D -->|gold.py| E[(gold_opening_stats)]
    D --> F[(gold_speed_trends)]
    D --> G[(gold_rating_gap)]
    E & F & G -->|site_export.py| H[Parquet files<br/>for the website]
```

| Layer   | Table                  | Grain                                                   |
| ------- | ---------------------- | ------------------------------------------------------- |
| Bronze  | `bronze_games`         | One row per game, raw PGN text, source file, load time  |
| Silver  | `silver_games`         | One row per unique game, typed columns                  |
| Silver  | `silver_quarantine`    | Rejected games with the reason, such as `missing_white_elo` |
| Gold    | `gold_opening_stats`   | Opening family × speed × 200-point rating band          |
| Gold    | `gold_speed_trends`    | Month × speed                                           |
| Gold    | `gold_rating_gap`      | Speed × 100-point rating difference                     |
| Ops     | `pipeline_runs`        | One row per month per run: row counts and duration      |

Bronze, silver and quarantine are partitioned by `source_month`. Gold tables are
rebuilt from all of silver on every run, so they always agree with it.

## Design decisions

- **Landing re-chunks the download.** Each month is one zstd file, which Spark
  cannot split across workers. Landing streams it once, holding one game in memory,
  and rewrites it as gzip files of 100,000 games so bronze reads them in parallel.
- **One record per game, straight from text.** Bronze reads with the record
  separator `"\n\n[Event "`, so Spark returns whole games without a custom parser.
  A blank line alone does not work: every game has one between its headers and
  its moves.
- **Reruns are safe.** Each run replaces its months' partitions (dynamic partition
  overwrite locally, Delta `replaceWhere` on Databricks) instead of appending.
- **Bad values become nulls, not job failures.** Databricks runs with ANSI SQL mode
  on, where casting `"?"` to an integer raises an error. Parsing guards every cast,
  and the local test session turns ANSI mode on so tests catch what Databricks would.
- **Validation quarantines instead of dropping.** A game missing a field the
  analysis needs goes to `silver_quarantine` with a reason. Across 2.9 million games,
  806 were quarantined: 574 unfinished games with no result, and 232 with a
  missing rating.
- **Speed comes from the clock, not the label.** Lichess's naming rule changed: in
  2013 a 10-minute game was "Classical", and today it is "Rapid". Silver computes
  speed from the time control with Lichess's current formula (base + 40 × increment)
  and keeps the original label as `event_speed`.

## Data-quality checks that found real problems

- **Game links changed format.** Older exports link to `lichess.org/<id>`, newer
  ones to `lichess.org/game/<id>`. The first parser read every new ID as `"game"`,
  and de-duplication collapsed 200,000 games into one, with no error. The pipeline
  now fails any month where more than 1% of games are duplicates, since Lichess IDs
  are unique.
- **Correspondence games have no increment.** Their time control is `"-"`, so
  splitting on `+` returns one element, and reading the second raises an
  out-of-bounds error in ANSI mode. Local ANSI mode caught this before Databricks
  did.

## Run it locally

Needs Python 3.10+ and Java 17+.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

```bash
# Land a month: all of it, or just the start with --max-games
python -m chess_lakehouse.landing --month 2013-01
python -m chess_lakehouse.landing --month 2026-11 --max-games 200000

# Bronze and silver for those months, then rebuild gold
python -m chess_lakehouse.pipeline --months 2013-01 2026-11

# Export gold as Parquet for the website
python -m chess_lakehouse.site_export
```

Tables are written as Parquet folders under `lakehouse/`. Query them with any
Parquet reader, for example DuckDB:

```sql
SELECT * FROM 'lakehouse/gold_speed_trends/*.parquet' ORDER BY source_month;
```

## Run it on Databricks

Runs on [Databricks Free Edition](https://www.databricks.com/learn/free-edition)
with serverless compute. A Databricks run of January 2013 matched the local run
exactly: 121,332 games in bronze, 121,114 in silver, 218 quarantined, and the same
gold figures. Unity Catalog records the lineage between the tables on its own:

![Unity Catalog lineage from silver_games to gold_speed_trends](docs/databricks-lineage.png)

1. In your workspace, create a Git folder from this repository
   (**Workspace → Create → Git folder**).
2. Open `notebooks/run_pipeline.py`.
3. Set the widgets. The defaults write to catalog `workspace`, schema `lichess`,
   and land files in the volume `workspace.lichess.landing`, all created if missing.
4. **Run all.**

Start with `2013-01` (17 MB). A recent full month is about 30 GB compressed and
90 million games, so try `max_games` first. If the workspace cannot download from
the internet, the notebook explains how to upload the file to the volume instead.

## Tests

```bash
pytest
```

The tests run Spark locally against `tests/data/sample.pgn`: eight games written to
cover every edge case found so far, including both link formats, a correspondence
game, an unknown rating, an unfinished game, an abandoned game, eval and clock
comments, and a duplicate. CI runs lint and tests on every push.

## Data

Game data comes from the [Lichess open database](https://database.lichess.org),
released under [CC0](https://creativecommons.org/publicdomain/zero/1.0/). Raw and
processed data are not committed to this repository. Gold tables and the website
export contain only aggregates, never player names.

# Databricks notebook source
# MAGIC %md
# MAGIC # Chess lakehouse: run the pipeline on Databricks
# MAGIC
# MAGIC Runs the same code as the local CLI, but writes managed Delta tables in Unity
# MAGIC Catalog instead of local Parquet folders.
# MAGIC
# MAGIC 1. Downloads each month from the Lichess open database into a Unity Catalog
# MAGIC    volume as gzip chunks (landing).
# MAGIC 2. Loads the chunks into `bronze_games`, then parses and validates them into
# MAGIC    `silver_games` and `silver_quarantine`. Each month replaces its own rows, so
# MAGIC    rerunning a month is safe.
# MAGIC 3. Rebuilds the three gold tables from all of silver.
# MAGIC
# MAGIC Set the widgets at the top, then **Run all**. Start with a small month such as
# MAGIC `2013-01` (17 MB, about 121,000 games) before trying a recent one.

# COMMAND ----------

# MAGIC %pip install zstandard>=0.22

# COMMAND ----------

dbutils.widgets.text("months", "2013-01", "Months (YYYY-MM, comma separated)")
dbutils.widgets.text("max_games", "", "Max games per month (blank = all)")
dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("schema", "lichess", "Schema")
dbutils.widgets.dropdown("download", "yes", ["yes", "no"], "Download from Lichess")

months = [m.strip() for m in dbutils.widgets.get("months").split(",") if m.strip()]
max_games = int(dbutils.widgets.get("max_games") or 0) or None
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
download = dbutils.widgets.get("download") == "yes"

# COMMAND ----------

# Make the package in ../src importable from this Git folder.
import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from pathlib import Path

from chess_lakehouse import pipeline
from chess_lakehouse.landing import land_month, validate_month
from chess_lakehouse.store import Store

for month in months:
    validate_month(month)

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.landing")
landing_root = f"/Volumes/{catalog}/{schema}/landing"
store = Store(kind="unity_catalog", catalog=catalog, schema=schema)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Landing
# MAGIC
# MAGIC If the download fails because the workspace cannot reach the internet, download
# MAGIC the `.pgn.zst` file yourself, upload it to the `landing` volume, set
# MAGIC **Download from Lichess** to `no`, and land it from the uploaded file:
# MAGIC
# MAGIC ```python
# MAGIC source = Path(f"{landing_root}/<file>.pgn.zst")
# MAGIC land_month(month, Path(landing_root), source=source)
# MAGIC ```

# COMMAND ----------

if download:
    for month in months:
        count = land_month(month, Path(landing_root), max_games=max_games)
        print(f"Landed {count:,} games for {month}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze, silver and gold

# COMMAND ----------

results, gold_counts = pipeline.run(spark, store, landing_root, months)
for r in results:
    print(
        f"{r.month}: {r.bronze_rows:,} bronze, {r.silver_rows:,} silver, "
        f"{r.quarantined_rows:,} quarantined, {r.duplicate_rows:,} duplicates "
        f"({r.seconds}s)"
    )
print(gold_counts)

# COMMAND ----------

display(
    spark.table(f"{catalog}.{schema}.pipeline_runs").orderBy("run_at", ascending=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Look at the results

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT opening_family,
               SUM(games) AS games,
               ROUND(SUM(white_wins + 0.5 * draws) / SUM(games), 3) AS white_score
        FROM {catalog}.{schema}.gold_opening_stats
        WHERE speed = 'blitz' AND rating_band = '1400-1599'
        GROUP BY opening_family
        HAVING SUM(games) >= 500
        ORDER BY white_score DESC
        """
    )
)

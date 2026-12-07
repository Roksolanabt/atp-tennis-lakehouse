# Alteryx → Databricks: how each step of this pipeline would look in Alteryx

This project is built in Databricks, but every transformation has a direct Alteryx Designer equivalent.
The table is a migration cheat-sheet: which Alteryx tool a step replaces and where to find it in the code.

| Alteryx tool | What it does | PySpark | Databricks SQL | Where in this project |
|---|---|---|---|---|
| Input Data / Directory | Read many CSV files at once (with the right code page) | `spark.readStream.format("cloudFiles")` (Auto Loader) or `spark.read.csv` | `read_files('/Volumes/...')` | `01_bronze_ingest` |
| Output Data | Write a table | `df.write.saveAsTable(...)` | `CREATE OR REPLACE TABLE ... AS SELECT` | every notebook |
| Select | Rename, retype, drop columns | `.select(F.col("a").alias("b"))`, `try_cast` | `try_cast(a AS INT) AS b` | `src/tennis/transforms.py` |
| DateTime | Parse `20240115` into a date | `to_date(try_to_timestamp(x, 'yyyyMMdd'))` | same | `yyyymmdd_to_date()` |
| RegEx | Extract / count patterns | `regexp_extract`, `regexp_extract_all` | same | sets and tie-breaks parsed from the score |
| Formula | Calculated fields, flags | `.withColumn("is_upset", ...)` | `CASE WHEN ...` | `clean_matches()` |
| Find Replace | Map codes to values | `create_map` lookup or a join | `JOIN mapping` | round name → round order |
| Filter | Keep rows by condition | `.filter("NOT is_walkover")` | `WHERE` | gold marts |
| Unique | Remove duplicates | `.dropDuplicates()` | `SELECT DISTINCT` | silver |
| Sort + Multi-Row Formula | Keep latest row per key | `row_number().over(Window.partitionBy(...).orderBy(...))` | `ROW_NUMBER() OVER (...)` | `dedup_latest()` |
| Transpose / Cross Tab | Reshape wide ↔ long | two `select`s + `unionByName` | `UNION ALL` | `player_match_view()`: winner/loser → two player rows |
| Join / Join Multiple | Combine sources; L/R outputs = unmatched rows | `.join(...)`, `"left_anti"` | `JOIN`, `LEFT ANTI JOIN` | DQ orphan checks, Elo history |
| Summarize | Group by + aggregates | `.groupBy().agg()` | `GROUP BY` | `04_gold_marts` |
| Running Total / Multi-Row | Window calculations | `Window` functions | `OVER (...)` | SCD2 snapshots (`last(..., ignorenulls)`) |
| Python tool | Custom logic | plain Python module | — | `src/tennis/elo.py` |
| Test / Message | Stop on bad data | `raise Exception(...)` | expectations in Lakeflow Pipelines | `03_data_quality` |
| Scheduler / Server | Run on a schedule | Lakeflow Jobs | Lakeflow Jobs | `databricks.yml` |
| Macro | Reusable block | Python function | SQL UDF / view | `src/tennis/` |

## How a migrated workflow is validated

A migration is done only when the new output equals the old one. `05_reconciliation` shows the pattern:

1. **Row counts** per table, old vs new — catches rows dropped or duplicated by joins and reshapes.
2. **Control totals** (e.g. wins must equal matches played, Grand Slam titles must equal Grand Slam finals).
3. **Cross-checks** between outputs (surface and head-to-head tables must cover every match).
4. Results are **stored in a table** (`atp_ops.recon_results`), so every run leaves evidence.

For a real Alteryx migration, the left side of each check is the Alteryx output and the right side the Databricks table.

## When to keep Alteryx vs move to Databricks

| Keep in Alteryx | Move to Databricks |
|---|---|
| Small, ad-hoc workflows owned by business users | Large volumes (hundreds of thousands of rows and more, like 58 seasons of matches here) |
| Heavy drag-and-drop use by non-coders | Logic that must be version-controlled, code-reviewed and unit-tested |
| One-off desktop analysis | Scheduled pipelines with dependencies, retries and monitoring |
| | Data that other teams and BI tools share through one governed catalog |

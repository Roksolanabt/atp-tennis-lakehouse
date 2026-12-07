# ATP Tennis Lakehouse on Databricks

End-to-end data engineering and analytics project on **Databricks Free Edition**, built on the whole Open Era
of men's professional tennis: ~198,000 tour-level matches from 1968 to 2025 and 7,600 player profiles. Raw CSV files are ingested **incrementally** with Auto Loader, cleaned and reshaped through a
**medallion architecture** (Bronze → Silver → Gold), validated, historised as an **SCD Type 2** dimension,
rated with an **Elo** model, orchestrated as a weekly **Lakeflow Job** and presented in an **AI/BI dashboard**.

**Stack:** Databricks · PySpark · Spark SQL · Delta Lake (MERGE, SCD2, time travel, liquid clustering) · Auto Loader ·
Unity Catalog (volumes, schemas, lineage) · Lakeflow Jobs · Databricks Asset Bundles · pytest · GitHub Actions ·
AI/BI Dashboards · Genie

## Questions the project answers

- Who has the best career win rate, and who dominates each surface (clay, grass, hard)?
- Does Elo predict match winners better than the official ATP ranking?
- Where do upsets happen most — which rounds, surfaces and tournament levels?
- How have serve and return statistics evolved season by season?
- Are Grand Slam champions getting older?
- Which rivalries were played most often, and who leads them?

## Architecture

```mermaid
flowchart LR
    CSV[TML-Database CSV files<br/>1 file per season<br/>+ player profiles] -->|upload| VOL[(Unity Catalog volume<br/>atp_bronze.raw)]
    VOL -->|Auto Loader<br/>new and updated files only| B[01 Bronze<br/>append-only Delta<br/>+ audit columns]
    B --> S[02 Silver<br/>typed matches and players<br/>+ player_matches unpivot]
    S --> DQ{03 Data quality<br/>13 rules}
    DQ -->|critical fail| STOP[Job stops]
    DQ -->|pass| G[04 Gold<br/>6 marts]
    DQ -->|pass| SCD[06 dim_player<br/>SCD Type 2 via MERGE]
    DQ -->|pass| ELO[07 Elo ratings<br/>Python model]
    G --> R[05 Reconciliation<br/>counts and totals across layers]
    G --> D[AI/BI Dashboard + Genie]
    ELO --> D
```

| Layer | Schema | Tables |
|---|---|---|
| Bronze | `workspace.atp_bronze` | `matches`, `players` exactly as received (strings) + `_source_file`, `_ingested_at` |
| Silver | `workspace.atp_silver` | `matches` (one row per match, liquid-clustered by date), `player_matches` (two rows per match, one per player), `players`, `dim_player_scd2` |
| Gold | `workspace.atp_gold` | `player_career_summary`, `player_surface_performance`, `serve_return_by_season`, `head_to_head`, `upsets`, `grand_slam_finals`, `elo_match_history`, `elo_player_ratings`, `elo_vs_ranking_accuracy` |
| Ops | `workspace.atp_ops` | `dq_results`, `recon_results` (history of every run), `checkpoints` volume for Auto Loader |

## Engineering highlights

- **Incremental ingestion:** Auto Loader with an `availableNow` trigger reads only new season files; `allowOverwrites`
  re-reads the current-season file when it is republished. Player profiles arrive in Windows-1252, not UTF-8,
  so each source declares its encoding. Bronze is append-only; a `full_refresh` switch rebuilds it.
- **ANSI-safe parsing:** Databricks serverless runs with ANSI SQL on, where a bad cast fails the whole query.
  All conversions from raw text use `try_cast` / `try_to_timestamp`; all ratios use `NULLIF` denominators.
- **Latest version wins:** silver de-duplicates by a hashed match key with a window function, so corrected or
  re-delivered data replaces older versions instead of duplicating them.
- **Reshaping:** each match is unpivoted into two player-perspective rows with serve stats and return stats
  (derived from the opponent's serve), which makes per-player analytics simple `GROUP BY`s.
- **SCD Type 2:** `dim_player_scd2` keeps the history of each player's country, hand and height with
  `valid_from` / `valid_to` / `is_current`, maintained by one atomic, idempotent Delta `MERGE`; includes a
  point-in-time join and time travel (`VERSION AS OF`).
- **Elo model:** sequential rating logic in a tested Python module, applied over ~196k matches in date and round order.
  A unit test on uneven matches caught a sign error in the loser's update that had made Elo worse than a coin flip
  for newcomers; after the fix Elo beats the official ranking.
- **Data quality:** unusable rows (e.g. winner and loser with the same id) go to a quarantine table with the reason;
  13 rules (uniqueness, referential integrity, plausible values, internal consistency of serve stats) run on every
  load — critical failures stop the job, warnings are logged with counts (on the full history: 1,104 matches without
  a surface, 125 implausible durations, 489 duplicate match numbers within a tournament).
- **Reconciliation:** 8 checks that row counts and totals match between layers (e.g. the unpivot produced exactly
  two rows per match, every match has one winner, career wins = matches played).
- **Orchestration as code:** 7-task Lakeflow Job with parallel branches in [databricks.yml](databricks.yml).
- **Testing & CI:** 13 pytest unit tests (run with ANSI mode, like Databricks) and lint in GitHub Actions on every push.

## Key findings

- **Elo beats the ranking:** over 2000–2025 (75,621 matches where both players were ranked), the higher-Elo player
  won 66.5% of the time vs 65.5% for the higher-ranked player.
- **Highest peak Elo of the Open Era:** Björn Borg (2587), Novak Djokovic (2572), John McEnroe (2557),
  Roger Federer (2547), Ivan Lendl (2517).
- **Data quality caught a source error:** in the 1984 Rotterdam final both Ivan Lendl and Jimmy Connors are stored
  under Lendl's player id. The row is quarantined (`atp_silver.matches_quarantine`) instead of stopping the pipeline
  or silently corrupting Lendl's and Connors' statistics.

> Add more after running on Databricks, for example:
> - Upsets are most frequent in round ... on ... courts (X%).
> - The average age of Grand Slam champions rose from X (2000–2004) to Y (2021–2025).

## Screenshots

> Add to `docs/`: dashboard, job run graph, Catalog lineage of a gold table, `dq_results`, an SCD2 player history.

## How to run

1. Create a free account: [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition).
2. Download [Tennismylife/TML-Database](https://github.com/Tennismylife/TML-Database) (**Code → Download ZIP**)
   and take `ATP_Database.csv` and `1968.csv` … `2025.csv` (skip `2026.csv` — the season is incomplete).
3. In Databricks: **Workspace → Create → Git folder** → paste this repository URL.
4. Run `notebooks/00_setup` (schemas and volumes).
5. **New → Add or upload data → Upload files to a volume** → `workspace / atp_bronze / raw` → upload
   `ATP_Database.csv` and seasons `1968.csv` … `2023.csv`.
6. Run the job (or notebooks 01 → 07). Then upload `2024.csv` and `2025.csv` and run again: only the new files are ingested.
7. Create the job in the UI (**Jobs & Pipelines → Create job**) or with the CLI:
   `databricks bundle deploy && databricks bundle run atp_pipeline`.
8. Build the dashboard from [`sql/dashboard_queries.sql`](sql/dashboard_queries.sql).

Run the unit tests locally (needs Java 17):

```bash
pip install -r requirements-dev.txt
pytest -q
```

## Repository structure

```
notebooks/
  00_setup.py               schemas, volumes, file check
  01_bronze_ingest.py       Auto Loader → append-only Delta
  02_silver_transform.py    typing, de-dup, quarantine, player_matches unpivot (uses src/tennis)
  03_data_quality.py        13 rules, results logged, job fails on critical errors
  04_gold_marts.sql         6 analytics marts
  05_reconciliation.py      cross-layer counts and totals
  06_dim_player_scd2.py     SCD Type 2 with MERGE, point-in-time join, time travel
  07_elo_ratings.py         Elo ratings and Elo vs ATP ranking accuracy
  extras/01_bronze_ingest_batch.py   non-incremental fallback
src/tennis/                 transforms.py, elo.py — reusable, unit-tested logic
tests/                      13 pytest unit tests (local Spark, ANSI mode)
.github/workflows/ci.yml    lint + tests on every push, bundle validation
sql/dashboard_queries.sql   datasets for the AI/BI dashboard
databricks.yml              job as code (Asset Bundle)
ALTERYX_MAPPING.md          Alteryx tool → PySpark / SQL equivalents + validation approach
```

## Data and license

Match and player data from [TML-Database](https://github.com/Tennismylife/TML-Database) by Tennismylife
([stats.tennismylife.org](https://stats.tennismylife.org/)), provided for educational and analytical purposes and
originally inspired by Jeff Sackmann's tennis_atp work under
[CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/). This project uses it for non-commercial learning only.

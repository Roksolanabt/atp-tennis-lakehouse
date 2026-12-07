# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: typed, cleaned, reshaped
# MAGIC - `matches`: one row per match — types, dates from `yyyymmdd`, round order, sets / tie-breaks parsed from the
# MAGIC   score, walkover / retirement / upset flags; re-delivered seasons de-duplicated (latest version wins)
# MAGIC - `player_matches`: every match **unpivoted** into two rows, one per player, with serve and return stats from
# MAGIC   that player's point of view — the table most analytics are built on
# MAGIC - `matches_quarantine`: rows that cannot be used, with the reason — kept for inspection, not silently dropped
# MAGIC - `players`: typed and de-duplicated (source file is Windows-1252, decoded in bronze)
# MAGIC
# MAGIC Logic lives in `src/tennis/transforms.py` and is covered by unit tests in `tests/`.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))   # repo root/src, works inside a Databricks Git folder

from tennis.transforms import (  # noqa: E402
    clean_matches,
    clean_players,
    player_match_view,
    split_valid_matches,
)

dbutils.widgets.text("catalog", "workspace")
CATALOG = dbutils.widgets.get("catalog")
B = f"{CATALOG}.atp_bronze"
S = f"{CATALOG}.atp_silver"


def bronze(name):
    return spark.table(f"{B}.{name}").drop("_source_file", "_rescued_data")


def save(df, name, cluster_by=None):
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    writer.saveAsTable(f"{S}.{name}")
    if cluster_by:  # liquid clustering: queries filtering on these columns read fewer files
        spark.sql(f"ALTER TABLE {S}.{name} CLUSTER BY ({cluster_by})")
    print(f"{name:<16} {spark.table(f'{S}.{name}').count():>10,} rows")

# COMMAND ----------

players = clean_players(bronze("players"))
save(players, "players")

# COMMAND ----------

# rows that cannot be used (e.g. winner and loser share an id) go to quarantine instead of breaking the job
matches, quarantine = split_valid_matches(clean_matches(bronze("matches")))
save(matches, "matches", cluster_by="tourney_date")
save(quarantine, "matches_quarantine")
display(spark.table(f"{S}.matches_quarantine").select(
    "quarantine_reason", "tourney_date", "tourney_name", "round", "winner_name", "loser_name", "score"))

# COMMAND ----------

# MAGIC %md ## Player point of view: 2 rows per match

# COMMAND ----------

player_matches = player_match_view(spark.table(f"{S}.matches"))
save(player_matches, "player_matches", cluster_by="player_id, season")

# COMMAND ----------

display(spark.sql(f"""
    SELECT season, COUNT(*) AS matches,
           ROUND(AVG(CASE WHEN is_upset THEN 1 ELSE 0 END) * 100, 1) AS upset_pct,
           SUM(CASE WHEN is_walkover THEN 1 ELSE 0 END) AS walkovers,
           SUM(CASE WHEN is_retirement THEN 1 ELSE 0 END) AS retirements
    FROM {S}.matches GROUP BY season ORDER BY season
"""))

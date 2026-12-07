# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Elo ratings: who is really the best?
# MAGIC The ATP ranking counts points from the last 52 weeks. **Elo** rates players by whom they beat: beating a strong
# MAGIC player earns more than beating a weak one. It is sequential (each match changes the ratings used in the next),
# MAGIC so it runs in plain Python (`src/tennis/elo.py`, unit-tested) over matches sorted by date and round.
# MAGIC
# MAGIC Outputs:
# MAGIC - `atp_gold.elo_match_history` — pre-match ratings and win probability for every match
# MAGIC - `atp_gold.elo_player_ratings` — latest and peak Elo per player
# MAGIC - `atp_gold.elo_vs_ranking_accuracy` — per season: how often the higher-Elo player won vs the higher-ranked one

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from tennis.elo import compute_elo  # noqa: E402

dbutils.widgets.text("catalog", "workspace")
C = dbutils.widgets.get("catalog")
S, G = f"{C}.atp_silver", f"{C}.atp_gold"

# COMMAND ----------

ordered = (
    spark.table(f"{S}.matches")
    .filter("NOT is_walkover")
    .select("match_id", "winner_id", "loser_id", "surface", "tourney_date", "round_order", "match_num")
    .orderBy("tourney_date", "round_order", "match_num")
    .toPandas()      # ~3k tour-level matches per season: small enough for the driver
)
history, final = compute_elo(
    ordered[["match_id", "winner_id", "loser_id", "surface"]].itertuples(index=False, name=None)
)
print(f"Rated {len(history):,} matches, {len(final):,} players")

# COMMAND ----------

history_df = spark.createDataFrame(history)
(history_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable(f"{G}.elo_match_history"))

# COMMAND ----------

# MAGIC %md ## Latest and peak rating per player

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.elo_player_ratings AS
WITH pre AS (   -- every player's rating before each of their matches
  SELECT h.winner_id AS player_id, h.winner_elo_pre AS elo, m.tourney_date
  FROM {G}.elo_match_history h JOIN {S}.matches m USING (match_id)
  UNION ALL
  SELECT h.loser_id, h.loser_elo_pre, m.tourney_date
  FROM {G}.elo_match_history h JOIN {S}.matches m USING (match_id)
)
SELECT
  pre.player_id,
  FIRST(p.full_name, true)                     AS player_name,
  FIRST(p.ioc, true)                           AS country,
  COUNT(*)                                     AS rated_matches,
  ROUND(MAX(elo), 0)                           AS peak_elo,
  ROUND(MAX_BY(elo, tourney_date), 0)          AS latest_elo,
  MAX(tourney_date)                            AS last_match_date
FROM pre LEFT JOIN {S}.players p ON pre.player_id = p.player_id
GROUP BY pre.player_id
""")

display(spark.sql(f"""
    SELECT player_name, country, peak_elo, latest_elo, rated_matches
    FROM {G}.elo_player_ratings WHERE rated_matches >= 100
    ORDER BY peak_elo DESC LIMIT 20
"""))

# COMMAND ----------

# MAGIC %md ## Does Elo predict winners better than the ATP ranking?

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.elo_vs_ranking_accuracy AS
SELECT
  m.season,
  COUNT(*)                                                                       AS matches,
  ROUND(AVG(CASE WHEN h.winner_elo_pre > h.loser_elo_pre THEN 1.0 ELSE 0.0 END) * 100, 1) AS elo_correct_pct,
  ROUND(AVG(CASE WHEN m.winner_rank < m.loser_rank THEN 1.0 ELSE 0.0 END) * 100, 1)       AS ranking_correct_pct
FROM {G}.elo_match_history h
JOIN {S}.matches m USING (match_id)
WHERE m.winner_rank IS NOT NULL AND m.loser_rank IS NOT NULL
  AND h.winner_elo_pre <> h.loser_elo_pre
GROUP BY m.season
""")
display(spark.table(f"{G}.elo_vs_ranking_accuracy").orderBy("season"))

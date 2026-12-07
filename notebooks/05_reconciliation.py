# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Reconciliation: do the numbers still add up?
# MAGIC Compares row counts and totals between layers — the same technique used to validate a workflow migration.
# MAGIC If a join or unpivot silently dropped or duplicated rows, this notebook catches it.
# MAGIC Results are appended to `atp_ops.recon_results`.

# COMMAND ----------

import uuid
from datetime import datetime, timezone

dbutils.widgets.text("catalog", "workspace")
C = dbutils.widgets.get("catalog")
RUN_ID = str(uuid.uuid4())
B, S, G = f"{C}.atp_bronze", f"{C}.atp_silver", f"{C}.atp_gold"
PLAYED = "NOT is_walkover"


def one(sql):
    v = spark.sql(sql).collect()[0][0]
    return float(v) if v is not None else 0.0


# (check, left description, left SQL, right description, right SQL)
RECONS = [
    ("matches: bronze distinct keys = silver + quarantine",
     "bronze.matches",
     f"SELECT COUNT(DISTINCT concat_ws('|', tourney_id, match_num, winner_id, loser_id)) FROM {B}.matches",
     "silver.matches + quarantine",
     f"SELECT (SELECT COUNT(*) FROM {S}.matches) + (SELECT COUNT(*) FROM {S}.matches_quarantine)"),
    ("player_matches = 2 x matches (unpivot lost nothing)",
     "silver.matches x 2", f"SELECT 2 * COUNT(*) FROM {S}.matches",
     "silver.player_matches", f"SELECT COUNT(*) FROM {S}.player_matches"),
    ("every match has exactly one winner",
     "silver.matches", f"SELECT COUNT(*) FROM {S}.matches",
     "silver.player_matches", f"SELECT SUM(won) FROM {S}.player_matches"),
    ("career wins = matches played",
     "silver.matches", f"SELECT COUNT(*) FROM {S}.matches WHERE {PLAYED}",
     "gold.player_career_summary", f"SELECT SUM(wins) FROM {G}.player_career_summary"),
    ("career wins = career losses",
     "gold wins", f"SELECT SUM(wins) FROM {G}.player_career_summary",
     "gold losses", f"SELECT SUM(losses) FROM {G}.player_career_summary"),
    ("surface table covers every played match with a surface",
     "silver.matches x 2", f"SELECT 2 * COUNT(*) FROM {S}.matches WHERE {PLAYED} AND surface IS NOT NULL",
     "gold.player_surface_performance", f"SELECT SUM(matches) FROM {G}.player_surface_performance"),
    ("head-to-head covers every played match",
     "silver.matches", f"SELECT COUNT(*) FROM {S}.matches WHERE {PLAYED}",
     "gold.head_to_head", f"SELECT SUM(matches) FROM {G}.head_to_head"),
    ("one Grand Slam champion per final",
     "silver.matches", f"SELECT COUNT(*) FROM {S}.matches WHERE tourney_level = 'G' AND round = 'F' AND {PLAYED}",
     "gold.player_career_summary",
     f"SELECT SUM(grand_slam_titles) FROM {G}.player_career_summary"),
]

# COMMAND ----------

now = datetime.now(timezone.utc)
rows = []
for name, l_desc, l_sql, r_desc, r_sql in RECONS:
    left, right = one(l_sql), one(r_sql)
    status = "PASS" if abs(left - right) < 0.5 else "FAIL"
    rows.append((RUN_ID, now, name, l_desc, left, r_desc, right, left - right, status))

results = spark.createDataFrame(
    rows,
    "run_id string, checked_at timestamp, check_name string, left_source string, left_value double, "
    "right_source string, right_value double, difference double, status string",
)
results.write.format("delta").mode("append").saveAsTable(f"{C}.atp_ops.recon_results")
display(results)

# COMMAND ----------

failed = [r[2] for r in rows if r[-1] == "FAIL"]
if failed:
    raise Exception(f"Reconciliation failed: {failed}")
print(f"All {len(rows)} reconciliation checks passed.")

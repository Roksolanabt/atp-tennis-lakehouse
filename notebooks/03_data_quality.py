# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Data quality checks
# MAGIC Each rule is a SQL query returning the number of **bad** rows. Results are appended to `atp_ops.dq_results`
# MAGIC (one row per check per run). A failed **critical** check stops the job before gold is built.
# MAGIC Warnings are expected on real data (e.g. impossible match durations) — they are logged, not hidden.

# COMMAND ----------

import uuid
from datetime import datetime, timezone

dbutils.widgets.text("catalog", "workspace")
CATALOG = dbutils.widgets.get("catalog")
S = f"{CATALOG}.atp_silver"
RUN_ID = str(uuid.uuid4())

# (check name, table, severity, SQL returning count of failing rows)
CHECKS = [
    ("matches_pk_unique", "matches", "critical",
     f"SELECT COUNT(*) - COUNT(DISTINCT match_id) FROM {S}.matches"),
    ("matches_date_not_null", "matches", "critical",
     f"SELECT COUNT(*) FROM {S}.matches WHERE tourney_date IS NULL"),
    ("winner_is_not_loser", "matches", "critical",
     f"SELECT COUNT(*) FROM {S}.matches WHERE winner_id = loser_id"),
    ("players_pk_unique", "players", "critical",
     f"SELECT COUNT(*) - COUNT(DISTINCT player_id) FROM {S}.players"),
    ("ranks_positive", "matches", "critical",
     f"SELECT COUNT(*) FROM {S}.matches WHERE winner_rank <= 0 OR loser_rank <= 0"),
    ("match_players_exist", "matches", "warning", f"""
        SELECT COUNT(*) FROM (
          SELECT winner_id AS pid FROM {S}.matches UNION ALL SELECT loser_id FROM {S}.matches
        ) m LEFT ANTI JOIN {S}.players p ON m.pid = p.player_id"""),
    ("tourney_match_num_unique", "matches", "warning",
     f"SELECT COUNT(*) - COUNT(DISTINCT tourney_id, match_num) FROM {S}.matches"),
    ("surface_known", "matches", "warning",
     f"SELECT COUNT(*) FROM {S}.matches WHERE surface IS NULL"),
    ("minutes_plausible", "matches", "warning",
     f"SELECT COUNT(*) FROM {S}.matches WHERE minutes IS NOT NULL AND (minutes < 10 OR minutes > 400)"),
    ("serve_stats_consistent", "matches", "warning",
     f"SELECT COUNT(*) FROM {S}.matches WHERE w_1stIn > w_svpt OR l_1stIn > l_svpt "
     f"OR w_bpSaved > w_bpFaced OR l_bpSaved > l_bpFaced"),
    ("score_present_unless_walkover", "matches", "warning",
     f"SELECT COUNT(*) FROM {S}.matches WHERE sets_played = 0 AND NOT is_walkover"),
    ("matches_quarantined", "matches_quarantine", "warning",
     f"SELECT COUNT(*) FROM {S}.matches_quarantine"),
    ("player_matches_two_rows_per_match", "player_matches", "critical",
     f"SELECT ABS((SELECT COUNT(*) FROM {S}.player_matches) - 2 * (SELECT COUNT(*) FROM {S}.matches))"),
]

# COMMAND ----------

now = datetime.now(timezone.utc)
rows = []
for name, table, severity, sql in CHECKS:
    failed = spark.sql(sql).collect()[0][0]
    status = "PASS" if failed == 0 else ("FAIL" if severity == "critical" else "WARN")
    rows.append((RUN_ID, now, name, table, severity, int(failed), status))

results = spark.createDataFrame(
    rows, "run_id string, checked_at timestamp, check_name string, table_name string, "
          "severity string, failed_rows long, status string"
)
results.write.format("delta").mode("append").saveAsTable(f"{CATALOG}.atp_ops.dq_results")
display(results)

# COMMAND ----------

failures = [r for r in rows if r[-1] == "FAIL"]
if failures:
    raise Exception(f"{len(failures)} critical data-quality check(s) failed: {[r[2] for r in failures]}")
print("All critical checks passed. Warnings are logged in atp_ops.dq_results.")

# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · dim_player as SCD Type 2 with Delta MERGE
# MAGIC Every match row records the player's country, height and hand **as they were at that time**. When these
# MAGIC change — a new country code, a corrected height, or an error in one source record — the dimension keeps
# MAGIC every version. (On the real data it surfaces a 1984 record where Lendl and Connors have hand and height swapped.) A **Slowly Changing Dimension
# MAGIC Type 2** keeps the full history: each version is a row with `valid_from`, `valid_to` and `is_current`, so a
# MAGIC match can be joined to the player's attributes *as of the match date*.
# MAGIC
# MAGIC How it runs:
# MAGIC 1. Build a **snapshot** "as of" a date: the latest known attributes of every player up to that date.
# MAGIC 2. `MERGE` the snapshot into the dimension in one atomic statement: changed players get their current row
# MAGIC    closed and a new version inserted; new players are inserted; unchanged players are untouched.
# MAGIC 3. On the first run, a snapshot every five seasons is replayed so the history builds up. Later runs apply only the
# MAGIC    latest snapshot — re-running is **idempotent** (no changes → no new rows).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "workspace")
C = dbutils.widgets.get("catalog")
S = f"{C}.atp_silver"
DIM = f"{C}.atp_silver.dim_player_scd2"
TRACKED = ["country", "hand", "height_cm"]

# COMMAND ----------

# every appearance of a player in a match, with the attributes recorded on that match
pm = spark.table(f"{S}.matches")
records = (
    pm.select(F.col("winner_id").alias("player_id"), F.col("winner_name").alias("player_name"),
              F.col("winner_ioc").alias("country"), F.col("winner_hand").alias("hand"),
              F.col("winner_ht").alias("height_cm"), F.col("tourney_date").alias("seen_at"))
    .unionByName(
        pm.select(F.col("loser_id").alias("player_id"), F.col("loser_name").alias("player_name"),
                  F.col("loser_ioc").alias("country"), F.col("loser_hand").alias("hand"),
                  F.col("loser_ht").alias("height_cm"), F.col("tourney_date").alias("seen_at"))
    )
    .filter(F.col("seen_at").isNotNull())
)


def snapshot_as_of(as_of):
    """Latest known attributes of every player up to `as_of` (a date).
    Each attribute takes its latest NON-NULL value, so a match with a missing height
    does not look like a change."""
    running = Window.partitionBy("player_id").orderBy("seen_at").rowsBetween(Window.unboundedPreceding, 0)
    latest = Window.partitionBy("player_id").orderBy(F.col("seen_at").desc())
    return (
        records.filter(F.col("seen_at") <= F.lit(as_of))
        .select("player_id", "player_name", "seen_at",
                *[F.last(c, ignorenulls=True).over(running).alias(c) for c in TRACKED])
        .withColumn("rn", F.row_number().over(latest))
        .filter("rn = 1")
        .select("player_id", "player_name", *TRACKED, F.col("seen_at").alias("effective_from"))
    )


def apply_scd2(snapshot):
    """Close changed current rows and insert their new versions in ONE atomic MERGE."""
    snapshot.createOrReplaceTempView("snapshot")
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in TRACKED)

    # Changed players appear twice in the source: once to close the old version (merge_key = id)
    # and once to insert the new version (merge_key = NULL never matches → INSERT).
    spark.sql(f"""
        MERGE INTO {DIM} t
        USING (
            SELECT s.player_id AS merge_key, s.* FROM snapshot s
            UNION ALL
            SELECT CAST(NULL AS STRING) AS merge_key, s.*
            FROM snapshot s
            JOIN {DIM} t ON t.player_id = s.player_id AND t.is_current
            WHERE {changed}
        ) s
        ON t.player_id = s.merge_key AND t.is_current
        WHEN MATCHED AND ({changed}) THEN UPDATE SET
            is_current = false,
            valid_to   = s.effective_from
        WHEN NOT MATCHED THEN INSERT
            (player_id, player_name, {", ".join(TRACKED)}, valid_from, valid_to, is_current)
            VALUES (s.player_id, s.player_name, {", ".join("s." + c for c in TRACKED)},
                    s.effective_from, NULL, true)
    """)

# COMMAND ----------

season_ends = [r.d for r in records.groupBy(F.year("seen_at").alias("y"))
               .agg(F.max("seen_at").alias("d")).orderBy("y").collect()]

if not spark.catalog.tableExists(DIM):
    spark.sql(f"""
        CREATE TABLE {DIM} (
            player_id STRING, player_name STRING,
            country STRING, hand STRING, height_cm INT,
            valid_from DATE, valid_to DATE, is_current BOOLEAN
        )
        CLUSTER BY (player_id)
        COMMENT 'Player attributes history (SCD Type 2)'
    """)
    bootstrap = season_ends[:-1][::5]    # every 5th season: enough to build history, few MERGEs on Free Edition
    print(f"Bootstrap: replaying {len(bootstrap)} snapshots")
    for d in bootstrap:
        apply_scd2(snapshot_as_of(d))

print(f"Applying latest snapshot as of {season_ends[-1]}")
apply_scd2(snapshot_as_of(season_ends[-1]))

# COMMAND ----------

# MAGIC %md ## Result: players whose country, hand or height changed have several versions

# COMMAND ----------

display(spark.sql(f"""
    SELECT COUNT(*) AS rows,
           COUNT(DISTINCT player_id) AS players,
           SUM(CASE WHEN is_current THEN 1 ELSE 0 END)     AS current_rows,
           SUM(CASE WHEN NOT is_current THEN 1 ELSE 0 END) AS historical_rows
    FROM {DIM}
"""))

display(spark.sql(f"""
    SELECT d.* FROM {DIM} d
    JOIN (SELECT player_id FROM {DIM} WHERE NOT is_current AND country IS NOT NULL
          GROUP BY player_id LIMIT 10) changed USING (player_id)
    ORDER BY player_id, valid_from
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Point-in-time join: which country did each Grand Slam champion represent on the day of the final?

# COMMAND ----------

display(spark.sql(f"""
    SELECT m.season, m.tourney_name, m.winner_name, d.country AS country_at_the_time
    FROM {S}.matches m
    JOIN {DIM} d
      ON d.player_id = m.winner_id
     AND m.tourney_date >= d.valid_from
     AND (d.valid_to IS NULL OR m.tourney_date < d.valid_to)
    WHERE m.tourney_level = 'G' AND m.round = 'F'
    ORDER BY m.tourney_date DESC
    LIMIT 20
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta time travel
# MAGIC Every write is a version; the table can be queried as it was before any MERGE.

# COMMAND ----------

history = spark.sql(f"DESCRIBE HISTORY {DIM}")
display(history.select("version", "timestamp", "operation", "operationMetrics"))

first_merge = history.filter("operation = 'MERGE'").agg(F.min("version")).collect()[0][0]
display(spark.sql(f"SELECT COUNT(*) AS rows_after_first_merge FROM {DIM} VERSION AS OF {first_merge}"))

# COMMAND ----------

display(spark.sql(f"OPTIMIZE {DIM}"))

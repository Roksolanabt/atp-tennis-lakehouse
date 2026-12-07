# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: incremental ingestion with Auto Loader
# MAGIC Auto Loader (`cloudFiles`) remembers in a checkpoint which files it has already loaded.
# MAGIC Every run picks up **only new files** dropped into the volume and appends them to bronze.
# MAGIC
# MAGIC Tennis data arrives one file per season — a natural incremental feed:
# MAGIC 1. Upload `1968.csv` … `2023.csv`, run the job.
# MAGIC 2. Upload `2024.csv` and `2025.csv`, run again — only the two new seasons are read.
# MAGIC 3. The current season file is updated during the year. Overwrite it in the volume with a newer version and
# MAGIC    run again: `allowOverwrites` re-reads the changed file, bronze gets the new rows appended, and silver keeps
# MAGIC    the latest version of every match.
# MAGIC
# MAGIC Bronze keeps the data exactly as it arrived (all columns as strings) plus `_source_file` and `_ingested_at`.
# MAGIC Set `full_refresh = true` to wipe bronze + checkpoints and reload everything.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.dropdown("full_refresh", "false", ["false", "true"])
CATALOG = dbutils.widgets.get("catalog")
FULL_REFRESH = dbutils.widgets.get("full_refresh") == "true"

RAW = f"/Volumes/{CATALOG}/atp_bronze/raw"
CHECKPOINTS = f"/Volumes/{CATALOG}/atp_ops/checkpoints"

# bronze table → (file name pattern, file encoding)
SOURCES = {
    # one file per season: 1968.csv … 2025.csv (not ongoing_tourneys.csv)
    "matches": ("[12][0-9][0-9][0-9].csv", "UTF-8"),
    # player profiles are NOT UTF-8: read them as Windows-1252, or names like "Müller" break
    "players": ("ATP_Database*.csv", "windows-1252"),
}

# COMMAND ----------

def ingest(table: str, pattern: str, encoding: str) -> None:
    target = f"{CATALOG}.atp_bronze.{table}"
    checkpoint = f"{CHECKPOINTS}/bronze_{table}"

    if FULL_REFRESH:
        spark.sql(f"DROP TABLE IF EXISTS {target}")
        dbutils.fs.rm(checkpoint, True)

    (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{checkpoint}/schema")
        .option("cloudFiles.inferColumnTypes", "false")      # bronze = strings; typing happens in silver
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.allowOverwrites", "true")    # the current season file is re-published weekly
        .option("pathGlobFilter", pattern)
        .option("header", "true")
        .option("encoding", encoding)
        .load(RAW)
        .withColumn("_source_file", F.col("_metadata.file_name"))
        .withColumn("_ingested_at", F.current_timestamp())
        .writeStream
        .option("checkpointLocation", checkpoint)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)                          # process what is new, then stop
        .toTable(target)
        .awaitTermination()
    )

# COMMAND ----------

results = []
for table, (pattern, encoding) in SOURCES.items():
    ingest(table, pattern, encoding)
    t = spark.table(f"{CATALOG}.atp_bronze.{table}")
    results.append((table, t.count(), t.select("_source_file").distinct().count()))
    print(f"{table:<10} {results[-1][1]:>10,} rows from {results[-1][2]} file(s)")

display(spark.createDataFrame(results, "table string, rows long, files long"))

# COMMAND ----------

# MAGIC %md Which seasons are loaded, and when each file arrived:

# COMMAND ----------

display(spark.sql(f"""
    SELECT _source_file, COUNT(*) AS matches, MIN(_ingested_at) AS ingested_at
    FROM {CATALOG}.atp_bronze.matches
    GROUP BY _source_file ORDER BY _source_file
"""))

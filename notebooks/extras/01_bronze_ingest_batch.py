# Databricks notebook source
# MAGIC %md
# MAGIC # 01 (fallback) · Bronze with a plain batch read
# MAGIC Use instead of `01_bronze_ingest` only if Auto Loader is unavailable. Reloads every file on each run.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
CATALOG = dbutils.widgets.get("catalog")
RAW = f"/Volumes/{CATALOG}/atp_bronze/raw"

SOURCES = {
    "matches": ("[12][0-9][0-9][0-9].csv", "UTF-8"),
    "players": ("ATP_Database*.csv", "windows-1252"),
}

# COMMAND ----------

for table, (pattern, encoding) in SOURCES.items():
    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .option("encoding", encoding)
        .option("pathGlobFilter", pattern)
        .load(RAW)
        .withColumn("_source_file", F.col("_metadata.file_name"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"{CATALOG}.atp_bronze.{table}"))
    print(f"{table:<10} {spark.table(f'{CATALOG}.atp_bronze.{table}').count():>10,} rows")

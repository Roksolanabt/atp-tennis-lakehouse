# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Creates the medallion schemas, the landing volume for raw CSV files and the checkpoints volume.
# MAGIC
# MAGIC **After running:** upload files from [Tennismylife/TML-Database](https://github.com/Tennismylife/TML-Database)
# MAGIC to `/Volumes/workspace/atp_bronze/raw/` (New → Add or upload data → Upload files to a volume):
# MAGIC - `ATP_Database.csv` (player profiles)
# MAGIC - `1968.csv` … `2023.csv` first; add `2024.csv` and `2025.csv` later to see incremental loading

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
CATALOG = dbutils.widgets.get("catalog")

for schema in ["atp_bronze", "atp_silver", "atp_gold", "atp_ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.atp_bronze.raw COMMENT 'Landing zone for raw tennis_atp CSV files'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.atp_ops.checkpoints COMMENT 'Auto Loader checkpoints'")

# COMMAND ----------

import re

files = sorted(f.name for f in dbutils.fs.ls(f"/Volumes/{CATALOG}/atp_bronze/raw"))
seasons = sorted(int(m.group(1)) for f in files if (m := re.fullmatch(r"(\d{4})\.csv", f)))

print("players file: ", "ATP_Database.csv" in files)
print("match seasons:", f"{seasons[0]}–{seasons[-1]} ({len(seasons)} files)" if seasons else "none yet")

# Databricks notebook source
# MAGIC %md
# MAGIC # 05: Delta Lake Maintenance
# MAGIC
# MAGIC Some basic Delta Lake maintenance commands. In the real world, you'd run these on a schedule 
# MAGIC (using Airflow or Databricks Workflows) to keep the tables optimized and clean up old files.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · DESCRIBE HISTORY — Full Delta Audit Log

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY streaming_db.silver_user_events;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · OPTIMIZE — Compact small files (critical after many appends)

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE streaming_db.silver_user_events;

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE streaming_db.silver_anime_metadata;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · VACUUM — Purge old file versions older than 7 days

# COMMAND ----------

# MAGIC %sql
# MAGIC -- NOTE: In Community Edition, retention 0 is needed because the cluster
# MAGIC -- doesn't run long. In production keep at 168 (7 days).
# MAGIC VACUUM streaming_db.silver_user_events RETAIN 0 HOURS;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Table Statistics — Helps Spark query optimizer

# COMMAND ----------

# MAGIC %sql
# MAGIC ANALYZE TABLE streaming_db.silver_user_events COMPUTE STATISTICS FOR ALL COLUMNS;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Data Quality Report

# COMMAND ----------

from pyspark.sql import functions as F

tables = {
    "bronze_anime_metadata":  "/tmp/streaming_lakehouse/bronze/anime_metadata",
    "bronze_user_events":     "/tmp/streaming_lakehouse/bronze/user_events",
    "silver_anime_metadata":  "/tmp/streaming_lakehouse/silver/anime_metadata",
    "silver_user_events":     "/tmp/streaming_lakehouse/silver/user_events",
    "gold_user_features":     "/tmp/streaming_lakehouse/gold/user_genre_features",
}

rows = []
for name, path in tables.items():
    try:
        df = spark.read.format("delta").load(path)
        rows.append((name, df.count(), len(df.columns)))
    except Exception as e:
        rows.append((name, -1, -1))

report = spark.createDataFrame(rows, ["table", "row_count", "column_count"])
display(report)

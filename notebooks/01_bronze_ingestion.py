# Databricks notebook source
# MAGIC %md
# MAGIC # 01: Bronze Layer - Raw Ingestion
# MAGIC
# MAGIC This script loads the raw json files into Bronze Delta tables without doing any filtering or schema enforcement. 
# MAGIC We just add some basic metadata so we know where the data came from.
# MAGIC
# MAGIC | Table | Mode | Location |
# MAGIC |-------|------|----------|
# MAGIC | `streaming_db.bronze_anime_metadata` | Overwrite | `/tmp/streaming_lakehouse/bronze/anime_metadata` |
# MAGIC | `streaming_db.bronze_user_events`    | Append    | `/tmp/streaming_lakehouse/bronze/user_events`    |

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, input_file_name, lit

# ── Paths ─────────────────────────────────────────────────────────────────────
RAW_BASE    = "/tmp/streaming_raw/"
BRONZE_BASE = "/tmp/streaming_lakehouse/bronze/"

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE DATABASE IF NOT EXISTS streaming_db
# MAGIC COMMENT 'Anime Streaming Lakehouse — Medallion Architecture';

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Anime Metadata → Bronze

# COMMAND ----------

df_anime_raw = (
    spark.read.json(f"{RAW_BASE}anime_metadata/*.json")
)

df_anime_bronze = (
    df_anime_raw
    .withColumn("_ingestion_timestamp", current_timestamp())
    .withColumn("_source_file",         input_file_name())
    .withColumn("_pipeline_version",    lit("1.0"))
)

(
    df_anime_bronze.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{BRONZE_BASE}anime_metadata")
)

print(f"✅ Bronze anime_metadata: {df_anime_bronze.count()} rows")
display(df_anime_bronze)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · User Streaming Events → Bronze

# COMMAND ----------

df_events_raw = (
    spark.read.json(f"{RAW_BASE}user_events/*.json")
)

df_events_bronze = (
    df_events_raw
    .withColumn("_ingestion_timestamp", current_timestamp())
    .withColumn("_source_file",         input_file_name())
    .withColumn("_pipeline_version",    lit("1.0"))
)

(
    df_events_bronze.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .save(f"{BRONZE_BASE}user_events")
)

print(f"✅ Bronze user_events: {df_events_bronze.count():,} rows")
display(df_events_bronze.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Register Tables in Hive Metastore

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS streaming_db.bronze_anime_metadata
    USING DELTA
    LOCATION '{BRONZE_BASE}anime_metadata'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS streaming_db.bronze_user_events
    USING DELTA
    LOCATION '{BRONZE_BASE}user_events'
""")

print("✅ Tables registered in streaming_db")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Quick Validation

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT event_type, COUNT(*) AS event_count
# MAGIC FROM streaming_db.bronze_user_events
# MAGIC GROUP BY event_type
# MAGIC ORDER BY event_count DESC;

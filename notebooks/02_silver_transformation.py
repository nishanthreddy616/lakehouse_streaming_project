# Databricks notebook source
# MAGIC %md
# MAGIC # 02: Silver Layer - Data Cleaning
# MAGIC
# MAGIC Here we clean up the Bronze tables to make them usable. The downstream tables and dashboards will read from these Silver tables.
# MAGIC
# MAGIC **What this does:**
# MAGIC - Removes duplicates
# MAGIC - Filters out rows with nulls in required columns
# MAGIC - Validates ranges (e.g. video position can't be negative)
# MAGIC - Parses timestamps
# MAGIC - Explodes the genre array so it's easier to aggregate later
# MAGIC - Fixes string casing

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, ArrayType, TimestampType
)

BRONZE_BASE = "/tmp/streaming_lakehouse/bronze/"
SILVER_BASE = "/tmp/streaming_lakehouse/silver/"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Silver Anime Metadata

# COMMAND ----------

df_anime_bronze = spark.read.format("delta").load(f"{BRONZE_BASE}anime_metadata")

# ── Transformations ──────────────────────────────────────────────────────────
df_anime_silver = (
    df_anime_bronze
    # De-duplicate on business key
    .dropDuplicates(["anime_id"])
    # Drop rows where critical fields are null
    .filter(F.col("anime_id").isNotNull() & F.col("title").isNotNull())
    # Cast and clean
    .select(
        F.col("anime_id").cast(StringType()),
        F.trim(F.col("title")).alias("title"),
        F.col("episodes").cast(IntegerType()),
        F.upper(F.trim(F.col("rating"))).alias("rating"),
        F.trim(F.col("studio")).alias("studio"),
        # Explode genres array → one genre per row (useful for aggregations)
        F.explode(F.col("genres")).alias("genre"),
    )
    .withColumn("genre", F.initcap(F.trim(F.col("genre"))))
    .withColumn("_silver_timestamp", F.current_timestamp())
)

# ── Write ────────────────────────────────────────────────────────────────────
(
    df_anime_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{SILVER_BASE}anime_metadata")
)

print(f"✅ Silver anime_metadata: {df_anime_silver.count()} rows (1 row per anime-genre pair)")
display(df_anime_silver)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Silver User Events

# COMMAND ----------

df_events_bronze = spark.read.format("delta").load(f"{BRONZE_BASE}user_events")

# ── Bad-record counts before filtering (shows data-quality awareness) ────────
total_raw        = df_events_bronze.count()
dupe_count       = total_raw - df_events_bronze.dropDuplicates(["event_id"]).count()
null_user_count  = df_events_bronze.filter(F.col("user_id").isNull()).count()
neg_pos_count    = df_events_bronze.filter(F.col("video_position_seconds") < 0).count()

print(f"📊 Bronze quality report:")
print(f"   Total rows:           {total_raw:,}")
print(f"   Duplicate event_ids:  {dupe_count:,}")
print(f"   Null user_ids:        {null_user_count:,}")
print(f"   Negative positions:   {neg_pos_count:,}")

# ── Transformations ──────────────────────────────────────────────────────────
df_events_silver = (
    df_events_bronze
    .dropDuplicates(["event_id"])
    .filter(
        F.col("user_id").isNotNull() &
        F.col("anime_id").isNotNull() &
        (F.col("video_position_seconds") >= 0)
    )
    .select(
        F.col("event_id").cast(StringType()),
        F.col("user_id").cast(StringType()),
        F.col("anime_id").cast(StringType()),
        F.col("episode_number").cast(IntegerType()),
        F.lower(F.trim(F.col("event_type"))).alias("event_type"),
        F.lower(F.trim(F.col("platform"))).alias("platform"),
        F.to_timestamp(F.col("timestamp")).alias("event_timestamp"),
        F.col("video_position_seconds").cast(IntegerType()),
        F.col("session_id").cast(StringType()),
    )
    # Derived partition column — used for efficient pruning in production
    .withColumn("event_date", F.to_date(F.col("event_timestamp")))
    .withColumn("_silver_timestamp", F.current_timestamp())
)

# ── Write ────────────────────────────────────────────────────────────────────
(
    df_events_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("event_date")             # partition for time-range queries
    .save(f"{SILVER_BASE}user_events")
)

clean_count = df_events_silver.count()
print(f"\n✅ Silver user_events: {clean_count:,} clean rows ({total_raw - clean_count} dropped)")
display(df_events_silver.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Register Silver Tables

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS streaming_db.silver_anime_metadata
    USING DELTA LOCATION '{SILVER_BASE}anime_metadata'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS streaming_db.silver_user_events
    USING DELTA LOCATION '{SILVER_BASE}user_events'
""")

print("✅ Silver tables registered")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Schema Validation & Row Counts

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'silver_anime_metadata' AS table_name, COUNT(*) AS row_count FROM streaming_db.silver_anime_metadata
# MAGIC UNION ALL
# MAGIC SELECT
# MAGIC     'silver_user_events',   COUNT(*) FROM streaming_db.silver_user_events;

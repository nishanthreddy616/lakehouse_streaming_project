# Databricks notebook source
# MAGIC %md
# MAGIC # 03: Gold Layer - Feature Engineering
# MAGIC
# MAGIC This script creates our final "Gold" table. We take the cleaned data from Silver and create a feature matrix for each user. 
# MAGIC This includes stuff like how much they like each genre, if they skip intros, etc. 
# MAGIC This is the kind of table you'd feed into a machine learning model to generate recommendations.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Features produced per user
# MAGIC | Feature | Description |
# MAGIC |---------|-------------|
# MAGIC | `action_affinity`   | Interaction count with Action anime |
# MAGIC | `drama_affinity`    | Interaction count with Drama anime  |
# MAGIC | `comedy_affinity`   | Interaction count with Comedy anime |
# MAGIC | `fantasy_affinity`  | Interaction count with Fantasy anime |
# MAGIC | `horror_affinity`   | Interaction count with Horror anime |
# MAGIC | `intro_skip_rate`   | % of sessions where user skips intro |
# MAGIC | `completion_rate`   | % of interactions that resulted in episode completion |
# MAGIC | `avg_watch_depth`   | Avg video position (proxy for engagement depth) |
# MAGIC | `preferred_platform`| Most-used streaming platform |
# MAGIC | `total_interactions`| Total event count (activity level proxy) |

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

SILVER_BASE = "/tmp/streaming_lakehouse/silver/"
GOLD_BASE   = "/tmp/streaming_lakehouse/gold/"

df_events = spark.read.format("delta").load(f"{SILVER_BASE}user_events")
df_anime  = spark.read.format("delta").load(f"{SILVER_BASE}anime_metadata")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Join Events × Anime (with genre)

# COMMAND ----------

# df_anime has one row per (anime_id, genre) — join enriches every event with its genre
df_joined = df_events.join(
    df_anime.select("anime_id", "genre"),
    on="anime_id",
    how="left"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Compute User-Level Aggregations

# COMMAND ----------

df_user_agg = df_joined.groupBy("user_id").agg(
    # ── Volume ────────────────────────────────────────────────────────────────
    F.count("event_id").alias("total_interactions"),

    # ── Genre affinity scores ─────────────────────────────────────────────────
    F.sum(F.when(F.col("genre") == "Action",     1).otherwise(0)).alias("action_affinity"),
    F.sum(F.when(F.col("genre") == "Drama",      1).otherwise(0)).alias("drama_affinity"),
    F.sum(F.when(F.col("genre") == "Comedy",     1).otherwise(0)).alias("comedy_affinity"),
    F.sum(F.when(F.col("genre") == "Fantasy",    1).otherwise(0)).alias("fantasy_affinity"),
    F.sum(F.when(F.col("genre") == "Horror",     1).otherwise(0)).alias("horror_affinity"),
    F.sum(F.when(F.col("genre") == "Sci-Fi",     1).otherwise(0)).alias("scifi_affinity"),
    F.sum(F.when(F.col("genre") == "Adventure",  1).otherwise(0)).alias("adventure_affinity"),

    # ── Behavioral features ───────────────────────────────────────────────────
    F.sum(F.when(F.col("event_type") == "skip_intro", 1).otherwise(0)).alias("intro_skip_count"),
    F.sum(F.when(F.col("event_type") == "complete",   1).otherwise(0)).alias("episodes_completed"),
    F.sum(F.when(F.col("event_type") == "buffer",     1).otherwise(0)).alias("buffer_event_count"),
    F.avg("video_position_seconds").alias("avg_watch_depth_seconds"),

    # ── Most used platform (mode approximation via count) ─────────────────────
    F.first("platform").alias("last_seen_platform"),
)

# ── Derived rate features (avoid divide-by-zero) ─────────────────────────────
df_features = df_user_agg.withColumn(
    "intro_skip_rate",
    F.round(F.col("intro_skip_count") / F.col("total_interactions"), 4)
).withColumn(
    "completion_rate",
    F.round(F.col("episodes_completed") / F.col("total_interactions"), 4)
).withColumn(
    "_feature_timestamp", F.current_timestamp()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Write Gold Feature Table

# COMMAND ----------

(
    df_features.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{GOLD_BASE}user_genre_features")
)

print(f"✅ Gold feature matrix: {df_features.count()} user profiles")
display(df_features.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Register Table + Optimize for ML Reads

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS streaming_db.gold_user_features
    USING DELTA
    LOCATION '{GOLD_BASE}user_genre_features'
""")

# Z-ORDER on user_id — speeds up point lookups from the ML serving layer
spark.sql("OPTIMIZE streaming_db.gold_user_features ZORDER BY (user_id)")

print("✅ Gold table registered and Z-Ordered on user_id")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Analytical Validation Queries

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Top 10 most engaged users
# MAGIC SELECT user_id, total_interactions, episodes_completed, completion_rate,
# MAGIC        action_affinity, drama_affinity, fantasy_affinity
# MAGIC FROM   streaming_db.gold_user_features
# MAGIC ORDER  BY total_interactions DESC
# MAGIC LIMIT  10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Distribution of genre affinity
# MAGIC SELECT
# MAGIC     'Action'    AS genre, SUM(action_affinity)    AS total_affinity FROM streaming_db.gold_user_features UNION ALL
# MAGIC SELECT 'Drama',          SUM(drama_affinity)             FROM streaming_db.gold_user_features UNION ALL
# MAGIC SELECT 'Comedy',         SUM(comedy_affinity)            FROM streaming_db.gold_user_features UNION ALL
# MAGIC SELECT 'Fantasy',        SUM(fantasy_affinity)           FROM streaming_db.gold_user_features
# MAGIC ORDER BY total_affinity DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## ✅ Pipeline Complete
# MAGIC
# MAGIC The `gold_user_features` table is now ready to be consumed by:
# MAGIC - A **collaborative filtering model** (e.g., ALS in SparkML)
# MAGIC - A **content-based recommender** using genre affinity scores
# MAGIC - A **Databricks Feature Store** registration for versioned ML serving
# MAGIC - A **BI Dashboard** in Databricks SQL to monitor user engagement trends

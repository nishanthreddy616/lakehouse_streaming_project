# Databricks notebook source
# MAGIC %md
# MAGIC # 04: Analytics Dashboard Queries
# MAGIC
# MAGIC Just some example SQL queries to show what you can do with the data once it's in the Gold/Silver tables. 
# MAGIC You could plug a BI tool like Tableau or Looker into these tables to make a dashboard.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Platform Engagement Breakdown
# MAGIC *Which devices do users prefer? Helps Product prioritise native app investments.*

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     platform,
# MAGIC     COUNT(DISTINCT user_id)   AS unique_users,
# MAGIC     COUNT(event_id)           AS total_events,
# MAGIC     ROUND(AVG(video_position_seconds) / 60, 2) AS avg_watch_minutes
# MAGIC FROM   streaming_db.silver_user_events
# MAGIC GROUP  BY platform
# MAGIC ORDER  BY total_events DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Intro Skip Rate by Anime
# MAGIC *High skip rates signal the intro is too long or users are binge-watching.*

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     a.title,
# MAGIC     COUNT(e.event_id)                                             AS total_events,
# MAGIC     SUM(CASE WHEN e.event_type = 'skip_intro' THEN 1 ELSE 0 END) AS intro_skips,
# MAGIC     ROUND(
# MAGIC         SUM(CASE WHEN e.event_type = 'skip_intro' THEN 1 ELSE 0 END)
# MAGIC         / COUNT(e.event_id) * 100, 2
# MAGIC     )                                                             AS skip_rate_pct
# MAGIC FROM   streaming_db.silver_user_events  e
# MAGIC JOIN   streaming_db.silver_anime_metadata a USING (anime_id)
# MAGIC GROUP  BY a.title
# MAGIC ORDER  BY skip_rate_pct DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Episode Completion Funnel by Genre
# MAGIC *Drama users finish more episodes than action users — confirms engagement depth.*

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     a.genre,
# MAGIC     COUNT(e.event_id)                                               AS total_events,
# MAGIC     SUM(CASE WHEN e.event_type = 'complete'    THEN 1 ELSE 0 END)  AS completions,
# MAGIC     ROUND(
# MAGIC         SUM(CASE WHEN e.event_type = 'complete' THEN 1 ELSE 0 END)
# MAGIC         / COUNT(e.event_id) * 100, 2
# MAGIC     )                                                               AS completion_rate_pct
# MAGIC FROM   streaming_db.silver_user_events     e
# MAGIC JOIN   streaming_db.silver_anime_metadata  a USING (anime_id)
# MAGIC GROUP  BY a.genre
# MAGIC ORDER  BY completion_rate_pct DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Daily Active Users (DAU) Trend
# MAGIC *Simulated over one day — in production this powers the executive KPI dashboard.*

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_date,
# MAGIC     COUNT(DISTINCT user_id)  AS dau,
# MAGIC     COUNT(event_id)          AS total_events,
# MAGIC     COUNT(DISTINCT anime_id) AS unique_titles_watched
# MAGIC FROM   streaming_db.silver_user_events
# MAGIC GROUP  BY event_date
# MAGIC ORDER  BY event_date;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Top 10 Users by Genre Affinity (Feature Store Preview)
# MAGIC *This is the row that would be served to the ML model for a recommendation request.*

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     user_id,
# MAGIC     action_affinity,
# MAGIC     drama_affinity,
# MAGIC     comedy_affinity,
# MAGIC     fantasy_affinity,
# MAGIC     completion_rate,
# MAGIC     intro_skip_rate,
# MAGIC     avg_watch_depth_seconds
# MAGIC FROM   streaming_db.gold_user_features
# MAGIC ORDER  BY total_interactions DESC
# MAGIC LIMIT  10;

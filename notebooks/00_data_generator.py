# Databricks notebook source
# MAGIC %md
# MAGIC # 00: Data Generator
# MAGIC
# MAGIC This script generates some fake data to act as our raw S3 landing zone. 
# MAGIC It generates two datasets:
# MAGIC 1. **Anime Metadata:** Fake data coming from an external API (like Jikan/MyAnimeList).
# MAGIC 2. **User Streaming Events:** Fake telemetry data from video players.

# COMMAND ----------

import json
import random
import uuid
import time
from datetime import datetime, timedelta

# ── Landing zone paths (mirrors S3 bucket structure) ──────────────────────────
RAW_BASE   = "/tmp/streaming_raw/"
ANIME_PATH = RAW_BASE + "anime_metadata/"
EVENT_PATH = RAW_BASE + "user_events/"

dbutils.fs.mkdirs(ANIME_PATH)
dbutils.fs.mkdirs(EVENT_PATH)

print(f"✅ Created landing zones:\n  {ANIME_PATH}\n  {EVENT_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Anime Catalog (Dimension data)

# COMMAND ----------

ANIME_CATALOG = [
    {"anime_id": "A101", "title": "Attack on Titan",             "genres": ["Action", "Drama", "Fantasy"],       "episodes": 87,   "rating": "R-17+",  "studio": "MAPPA"},
    {"anime_id": "A102", "title": "Jujutsu Kaisen",              "genres": ["Action", "Supernatural"],           "episodes": 47,   "rating": "R-17+",  "studio": "MAPPA"},
    {"anime_id": "A103", "title": "Spy x Family",                "genres": ["Action", "Comedy"],                 "episodes": 25,   "rating": "PG-13",  "studio": "Wit Studio"},
    {"anime_id": "A104", "title": "Demon Slayer",                "genres": ["Action", "Historical", "Supernatural"], "episodes": 55, "rating": "R-17+", "studio": "ufotable"},
    {"anime_id": "A105", "title": "My Hero Academia",            "genres": ["Action", "Sci-Fi"],                 "episodes": 138,  "rating": "PG-13",  "studio": "Bones"},
    {"anime_id": "A106", "title": "Chainsaw Man",                "genres": ["Action", "Fantasy", "Horror"],      "episodes": 12,   "rating": "R-17+",  "studio": "MAPPA"},
    {"anime_id": "A107", "title": "Frieren: Beyond Journey's End", "genres": ["Adventure", "Drama", "Fantasy"],  "episodes": 28,   "rating": "PG-13",  "studio": "Madhouse"},
    {"anime_id": "A108", "title": "One Piece",                   "genres": ["Action", "Adventure", "Fantasy"],  "episodes": 1109, "rating": "PG-13",  "studio": "Toei Animation"},
]

anime_file = f"/dbfs{ANIME_PATH}anime_catalog_v1.json"
with open(anime_file, "w") as f:
    for anime in ANIME_CATALOG:
        f.write(json.dumps(anime) + "\n")

print(f"✅ Generated {len(ANIME_CATALOG)} anime titles → {anime_file}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · User Streaming Events (Fact / telemetry data)
# MAGIC
# MAGIC Simulates the heartbeat + interaction events a video player sends.

# COMMAND ----------

USERS     = [f"user_{i:04d}" for i in range(1, 201)]      # 200 users
PLATFORMS = ["ios", "android", "web", "roku", "ps5", "xbox", "samsung_tv"]
EVENTS    = ["play", "pause", "seek", "heartbeat", "skip_intro", "complete", "buffer"]

random.seed(42)   # reproducibility
now = datetime.utcnow()
events = []

for _ in range(5000):
    anime  = random.choice(ANIME_CATALOG)
    ep_max = min(anime["episodes"], 50)
    events.append({
        "event_id":               str(uuid.uuid4()),
        "user_id":                random.choice(USERS),
        "anime_id":               anime["anime_id"],
        "episode_number":         random.randint(1, ep_max),
        "event_type":             random.choice(EVENTS),
        "platform":               random.choice(PLATFORMS),
        "timestamp":              (now - timedelta(seconds=random.randint(0, 86400))).isoformat() + "Z",
        "video_position_seconds": random.randint(0, 1440),
        "session_id":             str(uuid.uuid4()),
    })

events_file = f"/dbfs{EVENT_PATH}events_{int(time.time())}.json"
with open(events_file, "w") as f:
    for evt in events:
        f.write(json.dumps(evt) + "\n")

print(f"✅ Generated {len(events):,} streaming events → {events_file}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Verify

# COMMAND ----------

display(dbutils.fs.ls(ANIME_PATH))
display(dbutils.fs.ls(EVENT_PATH))

# Anime Streaming Lakehouse

This is a personal data engineering project I built to practice working with Databricks, Delta Lake, and PySpark. It implements the Medallion Architecture (Bronze, Silver, Gold) for a mock anime streaming service.

## Architecture

Basically, we simulate streaming data coming from various client SDKs (iOS, Android, Web, etc.) and run it through a typical data pipeline.

1. **Raw / Landing Zone**: Generated mock data goes here.
2. **Bronze**: Raw data ingested into Delta tables.
3. **Silver**: Cleaned up data (deduplication, type casting, basic validation).
4. **Gold**: Feature engineering for machine learning. We create a user-genre affinity matrix.

## Repo Structure

- `00_data_generator.py`: Generates the mock data
- `01_bronze_ingestion.py`: Moves raw data to Bronze
- `02_silver_transformation.py`: Cleans data and moves to Silver
- `03_gold_feature_store.py`: Builds the Gold features
- `docs/DATABRICKS_SETUP.md`: Guide to run this yourself on Databricks Community Edition
- `notebooks/`: Databricks-compatible notebooks

## Tech Stack

- Databricks
- Delta Lake
- PySpark
- Python 3.10

## How to Run

If you want to run this yourself, I wrote up a quick guide for the free Databricks Community Edition. You can find it here: [DATABRICKS_SETUP.md](docs/DATABRICKS_SETUP.md).

Basically just create a cluster, import the notebooks, and run them in order from 00 to 05.

## What it does

The pipeline takes raw streaming events and metadata, and ends up with a `gold_user_features` table. This table has features like `genre_preference_score`, `intro_skip_rate`, and `completion_rate` for each user. 

In a real app, you'd feed this into a recommendation engine to suggest new shows to users based on their watch history.

## License

MIT

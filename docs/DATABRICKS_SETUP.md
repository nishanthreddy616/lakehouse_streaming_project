# Running this on Databricks Community Edition

Here's how to run all the notebooks in this repo on a free Databricks Community Edition account.

## 1. Setup your account

1. Go to https://community.cloud.databricks.com/login.html
2. Sign up and make sure you pick the Community Edition (not the trial).
3. Log in.

Note: The community edition cluster shuts down after 2 hours of inactivity, and it's just a single node, but that's fine for this project since we're just doing a small demo.

## 2. Create a Cluster

1. Click "Compute" in the sidebar.
2. Create a new compute instance.
3. Call it whatever you want (e.g. `streaming-cluster`).
4. Pick Databricks Runtime 14.3 LTS or newer.
5. Create it and wait a few minutes for it to start.

## 3. Import the Notebooks

1. Go to "Workspace" > "Home".
2. Click the three dots and choose "Import".
3. Upload all the python files from the `notebooks/` folder. Databricks will automatically convert them to notebooks since they have the `# Databricks notebook source` header at the top of the file.

## 4. Run the code

Before running a notebook, make sure you attach it to your cluster using the dropdown at the top left.

Run them in this order using "Run All":
- `00_data_generator.py` (takes about 30 seconds, creates mock data)
- `01_bronze_ingestion.py` (takes about a minute, writes to bronze delta tables)
- `02_silver_transformation.py` (cleans data, takes 1-2 mins)
- `03_gold_feature_store.py` (does the feature engineering, takes 2-3 mins)
- `04_analytics_dashboard.py` (runs some sql queries to show the results)
- `05_delta_maintenance.py` (runs some cleanup tasks like optimize and vacuum)

## Exploring the data

You can use the SQL Editor in Databricks to query the tables. Just make sure to select `hive_metastore` and `streaming_db` in the catalog. For example:

```sql
SELECT * FROM streaming_db.gold_user_features LIMIT 10;
```

If you want to start over at any point, you can just delete the folders in DBFS and re-run the generator notebook.

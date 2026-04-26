# Billboard Breakout Predictor

An end-to-end ETL data pipeline that processes music chart and streaming data to predict artist breakout potential using machine learning. The pipeline integrates data from Spotify, Billboard, MusicBrainz, and US Census sources, processes it with PySpark on Google Cloud Storage, and loads results into Snowflake for visualization in Tableau.

---

## Data Sources

### Spotify

Download weekly regional chart CSVs from:

```
https://charts.spotify.com/charts/view/regional-us-weekly/2022-01-06
```

Download every week from January 6, 2022 through February 26, 2026. Organize files in a year-partitioned folder:

```
Spotify/
├── 2022/
├── 2023/
├── 2024/
├── 2025/
└── 2026/
```

### Billboard Hot 100

Clone the following repository:

```
https://github.com/utdata/rwd-billboard-data/tree/main/data-scraped/hot-100
```

### MusicBrainz

Download and extract the required JSON dumps:

```bash
curl -O https://musicbrainz.org/pub/musicbrainz/data/json-dumps/LATEST/area.tar.xz
curl -O https://musicbrainz.org/pub/musicbrainz/data/json-dumps/LATEST/artist.tar.xz
curl -O https://musicbrainz.org/pub/musicbrainz/data/json-dumps/LATEST/release-group.tar.xz

tar -xvf area.tar.xz
tar -xvf artist.tar.xz
tar -xvf release-group.tar.xz
```

### Census Data

Download CSV files from the US Census Bureau:

- https://data.census.gov/table/ACSDP1Y2024.DP05?g=010XX00US$0400000
- https://data.census.gov/table/ACSDP1Y2023.DP05?g=010XX00US$0400000
- https://data.census.gov/table/ACSDP1Y2022.DP05?g=010XX00US$0400000

For each: click **Download → CSV: Table-view (.csv) → Download Data** and rename the files:

```
ACSDP1Y2024.DP05.csv
ACSDP1Y2023.DP05.csv
ACSDP1Y2022.DP05.csv
```

---

## Data Processing

### Billboard

Reads weekly Billboard CSVs from `data-scraped/hot-100/` and outputs a monthly combined dataset to `data-process/`:

```bash
python data_collection/build_hot100_monthly.py
```

Outputs:
- `hot100_monthly_combined.csv`
- `hot100_monthly_selected_files.txt`

### Spotify

Reads all CSVs from `Spotify/` and combines them into a single sorted dataset:

```bash
python data_collection/combine_spotify.py
```

Output: `streaming_data.csv`

---

## Google Cloud Storage

Create a GCS bucket with the following structure:

```
gs://msba405-group4-data/
└── raw/
    ├── billboard/
    ├── census/
    ├── musicbrainz/
    │   ├── area/
    │   ├── artist/
    │   └── release_group/
    └── spotify/
```

Upload files:
- `hot100_monthly_combined.csv` and `hot100_monthly_selected_files.txt` → `raw/billboard/`
- `streaming_data.csv` → `raw/spotify/`
- `ACSDP1Y20**.DP05.csv` files → `raw/census/`
- `area/`, `artist/`, `release-group/` → their respective `raw/musicbrainz/` directories

---

## Spark Processing

PySpark jobs read from `gs://msba405-group4-data/raw/` and write processed Parquet files to `gs://msba405-group4-data/processed/`.

Run each job individually:

```bash
spark-submit spark/census_spark_processing.py
spark-submit spark/musicbrainz_spark_processing.py
spark-submit spark/spotify_spark_processing.py
spark-submit spark/billboard_spark_processing.py
```

---

## Machine Learning

Reads processed data from `gs://msba405-group4-data/processed/` and writes predictions to `gs://msba405-group4-data/models/`:

- `artist_breakout_predictions.csv`
- `artist_predictions_enriched.csv`

Run the model:

```bash
python machine_learning/ml_script.py
```

The Jupyter notebook `machine_learning/ml_model.ipynb` contains exploratory analysis and model development.

---

## Snowflake

Set the following environment variables with your Snowflake credentials:

```bash
export SNOWSQL_ACCOUNT=<your_account_identifier>
export SNOWSQL_USER=<your_username>
export SNOWSQL_PWD=<your_password>
export SNOWSQL_ROLE=<your_role>
export SNOWSQL_WAREHOUSE=<your_warehouse>
export SNOWSQL_DATABASE=<your_database>
export SNOWSQL_SCHEMA=<your_schema>
```

Run the SQL setup:

```bash
snowsql -f snowflake/sql_code.sql
```

---

## Running the Full Pipeline

### Prerequisites

1. Authenticate with Google Cloud:

```bash
gcloud auth application-default login
```

2. Install required packages:

```bash
pip install gcsfs pyarrow fastparquet
```

3. Ensure `snowsql` is installed locally.

### Execute

From the repository root:

```bash
bash pipeline.sh
```

---

## Tableau

View the dashboard at:

https://public.tableau.com/views/405TableauVisualizations/BreakoutLeaderboard

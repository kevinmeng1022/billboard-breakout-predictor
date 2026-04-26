-- STEP 1: DATABASE & SCHEMAS

CREATE DATABASE IF NOT EXISTS MSBA405_GROUP4;
USE DATABASE MSBA405_GROUP4;

CREATE WAREHOUSE IF NOT EXISTS my_wh
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 100
  AUTO_RESUME = TRUE;

USE WAREHOUSE my_wh;

CREATE SCHEMA IF NOT EXISTS STAGING;    -- raw loads land here first
CREATE SCHEMA IF NOT EXISTS PRODUCTION; -- promoted clean tables live here
CREATE SCHEMA IF NOT EXISTS VIEWS;      -- pre-aggregated views for Tableau

USE SCHEMA STAGING;

-- STEP 2: STORAGE INTEGRATIONS
-- 
-- Integration 1: Spark processed parquet files
CREATE STORAGE INTEGRATION IF NOT EXISTS gcs_processed_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = GCS
  ENABLED = TRUE
  STORAGE_ALLOWED_LOCATIONS = (
    'gcs://msba405-group4-data/processed/'
  );
  DESC INTEGRATION gcs_processed_int;

-- Integration 2: ML model predictions CSV
CREATE STORAGE INTEGRATION IF NOT EXISTS gcs_models_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = GCS
  ENABLED = TRUE
  STORAGE_ALLOWED_LOCATIONS = (
    'gcs://msba405-group4-data/models/'
  );
  DESC STORAGE INTEGRATION gcs_models_int;
-- !! IMPORTANT — After creating each integration, run DESC and grant the
-- returned service account Storage Object Viewer in GCP IAM for that bucket:

-- STEP 3: EXTERNAL STAGES
-- Parquet stages → gcs_processed_int (msba405-group4-data-processed)
-- CSV stage      → gcs_models_int    (msba405-group4-data-models)
-- =============================================================================

-- Billboard parquet (from billboard_spark_processing.py)
CREATE STAGE IF NOT EXISTS stage_billboard
  URL = 'gcs://msba405-group4-data/processed/billboard_data/'
  STORAGE_INTEGRATION = gcs_processed_int
  FILE_FORMAT = (TYPE = PARQUET);

-- Spotify parquet (from spotify_spark_processing.py)
CREATE STAGE IF NOT EXISTS stage_spotify
  URL = 'gcs://msba405-group4-data/processed/spotify_processed/'
  STORAGE_INTEGRATION = gcs_processed_int
  FILE_FORMAT = (TYPE = PARQUET);

-- MusicBrainz parquet (from musicbrainz_spark_processing.py)
CREATE STAGE IF NOT EXISTS stage_musicbrainz
  URL = 'gcs://msba405-group4-data/processed/musicbrainz_data/'
  STORAGE_INTEGRATION = gcs_processed_int
  FILE_FORMAT = (TYPE = PARQUET);

-- Census parquet (from census_spark_processing.py)
CREATE STAGE IF NOT EXISTS stage_census
  URL = 'gcs://msba405-group4-data/processed/census_data/'
  STORAGE_INTEGRATION = gcs_processed_int
  FILE_FORMAT = (TYPE = PARQUET);

-- ML predictions CSV — separate models bucket
CREATE STAGE IF NOT EXISTS stage_models
  URL = 'gcs://msba405-group4-data/models/'
  STORAGE_INTEGRATION = gcs_models_int
  FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1);

-- Verify each stage can see your files before proceeding:
LIST @stage_billboard;
LIST @stage_spotify;
LIST @stage_musicbrainz;
LIST @stage_census;
LIST @stage_models;


-- =============================================================================
-- STEP 4: STAGING TABLES
-- =============================================================================

-- From stage_billboard/billboard_clean/
CREATE OR REPLACE TABLE STAGING.STG_BILLBOARD_CLEAN (
  chart_week        DATE,
  chart_date        DATE,
  title             VARCHAR,
  performer         VARCHAR,
  current_week      INT,
  peak_pos          INT,
  wks_on_chart      INT,
  last_week         INT,
  title_clean       VARCHAR,
  performer_clean   VARCHAR
);

-- From stage_billboard/artist_first_appearance/
CREATE OR REPLACE TABLE STAGING.STG_ARTIST_FIRST_APPEARANCE (
  artist              VARCHAR,
  first_hot100_week   DATE,
  total_chart_entries INT,
  best_chart_rank     INT
);

-- From stage_billboard/song_history/
CREATE OR REPLACE TABLE STAGING.STG_SONG_HISTORY (
  title_clean        VARCHAR,
  performer_clean    VARCHAR,
  first_chart_week   DATE,
  last_chart_week    DATE,
  best_rank          INT,
  max_weeks_on_chart INT,
  chart_entries      INT
);

-- From stage_billboard/artist_chart_summary/
CREATE OR REPLACE TABLE STAGING.STG_ARTIST_CHART_SUMMARY (
  artist              VARCHAR,
  chart_week          DATE,
  songs_on_chart      INT,
  best_rank_that_week INT,
  avg_rank_that_week  FLOAT
);

-- From stage_spotify/
CREATE OR REPLACE TABLE STAGING.STG_SPOTIFY_WEEKLY (
  artist                VARCHAR,
  date                  DATE,
  total_streams         BIGINT,
  track_count           INT,
  avg_rank              FLOAT,
  previous_streams      BIGINT,
  stream_growth         FLOAT,
  rolling_4week_streams BIGINT
);

-- From stage_musicbrainz/artists_model/
CREATE OR REPLACE TABLE STAGING.STG_ARTISTS_MODEL (
  artist_id           VARCHAR,
  artist_name         VARCHAR,
  artist_name_clean   VARCHAR,
  artist_type         VARCHAR,
  country_code        VARCHAR,
  area_name           VARCHAR,
  area_type           VARCHAR,
  iso_3166_1_codes    VARCHAR,
  start_year          INT,
  is_active           INT,
  num_release_groups  INT,
  first_release_year  INT,
  latest_release_year INT,
  album_count         INT,
  single_count        INT,
  ep_count            INT
);

-- From stage_musicbrainz/artist_aliases/
CREATE OR REPLACE TABLE STAGING.STG_ARTIST_ALIASES (
  artist_id        VARCHAR,
  artist_name      VARCHAR,
  alias_name       VARCHAR,
  alias_locale     VARCHAR,
  is_primary_alias VARCHAR,
  alias_type       VARCHAR,
  alias_name_clean VARCHAR
);

-- From stage_census/census_state_features/
CREATE OR REPLACE TABLE STAGING.STG_CENSUS_STATE_FEATURES (
  year                INT,
  state               VARCHAR,
  total_population    FLOAT
);

-- From stage_models/ (msba405-group4-data-models bucket)
CREATE OR REPLACE TABLE STAGING.STG_BREAKOUT_PREDICTIONS (
  artist_norm          VARCHAR,
  breakout_probability FLOAT
);

CREATE OR REPLACE TABLE STAGING.STG_ARTIST_PREDICTIONS_ENRICHED (
    artist_norm          VARCHAR,
    breakout_probability FLOAT,
    country_code         VARCHAR,
    country_name         VARCHAR
);

-- =============================================================================
-- STEP 5: COPY INTO STAGING
-- Parquet loads → msba405-group4-data-processed via gcs_processed_int
-- CSV load      → msba405-group4-data-models    via gcs_models_int
-- =============================================================================

COPY INTO STAGING.STG_BILLBOARD_CLEAN
FROM (
  SELECT
    $1:chart_week::DATE,
    $1:chart_date::DATE,
    $1:title::VARCHAR,
    $1:performer::VARCHAR,
    $1:current_week::INT,
    $1:peak_pos::INT,
    $1:wks_on_chart::INT,
    $1:last_week::INT,
    $1:title_clean::VARCHAR,
    $1:performer_clean::VARCHAR
  FROM @stage_billboard/billboard_clean/
)
FILE_FORMAT = (TYPE = PARQUET)
ON_ERROR = CONTINUE;

COPY INTO STAGING.STG_ARTIST_FIRST_APPEARANCE
FROM (
  SELECT
    $1:artist::VARCHAR,
    $1:first_hot100_week::DATE,
    $1:total_chart_entries::INT,
    $1:best_chart_rank::INT
  FROM @stage_billboard/artist_first_appearance/
)
FILE_FORMAT = (TYPE = PARQUET)
ON_ERROR = CONTINUE;

COPY INTO STAGING.STG_SONG_HISTORY
FROM (
  SELECT
    $1:title_clean::VARCHAR,
    $1:performer_clean::VARCHAR,
    $1:first_chart_week::DATE,
    $1:last_chart_week::DATE,
    $1:best_rank::INT,
    $1:max_weeks_on_chart::INT,
    $1:chart_entries::INT
  FROM @stage_billboard/song_history/
)
FILE_FORMAT = (TYPE = PARQUET)
ON_ERROR = CONTINUE;

COPY INTO STAGING.STG_ARTIST_CHART_SUMMARY
FROM (
  SELECT
    $1:artist::VARCHAR,
    $1:chart_week::DATE,
    $1:songs_on_chart::INT,
    $1:best_rank_that_week::INT,
    $1:avg_rank_that_week::FLOAT
  FROM @stage_billboard/artist_chart_summary/
)
FILE_FORMAT = (TYPE = PARQUET)
ON_ERROR = CONTINUE;

COPY INTO STAGING.STG_SPOTIFY_WEEKLY
FROM (
  SELECT
    $1:artist::VARCHAR,
    $1:date::DATE,
    $1:total_streams::BIGINT,
    $1:track_count::INT,
    $1:avg_rank::FLOAT,
    $1:previous_streams::BIGINT,
    $1:stream_growth::FLOAT,
    $1:rolling_4week_streams::BIGINT
  FROM @stage_spotify/
)
FILE_FORMAT = (TYPE = PARQUET)
ON_ERROR = CONTINUE;

COPY INTO STAGING.STG_ARTISTS_MODEL
FROM (
  SELECT
    $1:artist_id::VARCHAR,
    $1:artist_name::VARCHAR,
    $1:artist_name_clean::VARCHAR,
    $1:artist_type::VARCHAR,
    $1:country_code::VARCHAR,
    $1:area_name::VARCHAR,
    $1:area_type::VARCHAR,
    $1:iso_3166_1_codes::VARCHAR,
    $1:start_year::INT,
    $1:is_active::INT,
    $1:num_release_groups::INT,
    $1:first_release_year::INT,
    $1:latest_release_year::INT,
    $1:album_count::INT,
    $1:single_count::INT,
    $1:ep_count::INT
  FROM @stage_musicbrainz/artists_model/
)
FILE_FORMAT = (TYPE = PARQUET)
ON_ERROR = CONTINUE;

COPY INTO STAGING.STG_ARTIST_ALIASES
FROM (
  SELECT
    $1:artist_id::VARCHAR,
    $1:artist_name::VARCHAR,
    $1:alias_name::VARCHAR,
    $1:alias_locale::VARCHAR,
    $1:is_primary_alias::VARCHAR,
    $1:alias_type::VARCHAR,
    $1:alias_name_clean::VARCHAR
  FROM @stage_musicbrainz/artist_aliases/
)
FILE_FORMAT = (TYPE = PARQUET)
ON_ERROR = CONTINUE;

COPY INTO STAGING.STG_CENSUS_STATE_FEATURES
FROM (
  SELECT
    $1:year::INT,
    $1:state::VARCHAR,
    $1:total_population::FLOAT
  FROM @stage_census/census_state_features/
)
FILE_FORMAT = (TYPE = PARQUET)
ON_ERROR = CONTINUE;

-- CSV load from msba405-group4-data-models (uses separate gcs_models_int)
COPY INTO STAGING.STG_BREAKOUT_PREDICTIONS
FROM @stage_models/artist_breakout_predictions.csv
FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1)
ON_ERROR = CONTINUE;

COPY INTO STAGING.STG_ARTIST_PREDICTIONS_ENRICHED
FROM @stage_models/artist_predictions_enriched.csv
FILE_FORMAT = (
    TYPE                         = CSV
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    SKIP_HEADER                  = 1
    FIELD_DELIMITER              = ','
    NULL_IF                      = ('', 'NULL', 'null')
    EMPTY_FIELD_AS_NULL          = TRUE
    ENCODING                     = 'UTF-8'
)
ON_ERROR = CONTINUE;

-- Verify it loaded correctly
SELECT COUNT(*) FROM STAGING.STG_ARTIST_PREDICTIONS_ENRICHED;
SELECT * FROM STAGING.STG_ARTIST_PREDICTIONS_ENRICHED LIMIT 10;

-- =============================================================================
-- STEP 6: PRODUCTION TABLES (promoted from staging after validation)
-- =============================================================================

USE SCHEMA PRODUCTION;

CREATE OR REPLACE TABLE PRODUCTION.DIM_ARTIST AS
SELECT
  artist_id,
  artist_name,
  artist_name_clean,
  artist_type,
  country_code,
  area_name,
  area_type,
  iso_3166_1_codes,
  start_year,
  is_active,
  num_release_groups,
  first_release_year,
  latest_release_year,
  album_count,
  single_count,
  ep_count
FROM STAGING.STG_ARTISTS_MODEL;

CREATE OR REPLACE TABLE PRODUCTION.DIM_STATE AS
SELECT
  state,
  total_population,
  year AS census_year
FROM STAGING.STG_CENSUS_STATE_FEATURES;

-- Date spine covering full range of chart and streaming data
CREATE OR REPLACE TABLE PRODUCTION.DIM_DATE AS
WITH date_spine AS (
  SELECT DATEADD(DAY, SEQ4(), '2010-01-01'::DATE) AS date_key
  FROM TABLE(GENERATOR(ROWCOUNT => 6000))
)
SELECT
  date_key,
  YEAR(date_key)      AS year,
  QUARTER(date_key)   AS quarter,
  MONTH(date_key)     AS month,
  WEEKISO(date_key)   AS week,
  MONTHNAME(date_key) AS month_name
FROM date_spine;

CREATE OR REPLACE TABLE PRODUCTION.FACT_BILLBOARD_CHART AS
SELECT
  b.title_clean,
  b.performer_clean,
  b.chart_week,
  b.current_week,
  b.peak_pos,
  b.wks_on_chart,
  b.last_week,
  a.first_hot100_week,
  a.total_chart_entries,
  a.best_chart_rank
FROM STAGING.STG_BILLBOARD_CLEAN b
LEFT JOIN STAGING.STG_ARTIST_FIRST_APPEARANCE a
  ON lower(trim(b.performer_clean)) = lower(trim(a.artist));

CREATE OR REPLACE TABLE PRODUCTION.FACT_SPOTIFY_WEEKLY AS
SELECT
  artist,
  date,
  total_streams,
  track_count,
  avg_rank,
  stream_growth,
  rolling_4week_streams
FROM STAGING.STG_SPOTIFY_WEEKLY;

CREATE OR REPLACE TABLE PRODUCTION.FACT_BREAKOUT_PREDICTIONS AS
SELECT
  artist_norm,
  breakout_probability,
  CASE
    WHEN breakout_probability >= 0.70 THEN '1 - High (70%+)'
    WHEN breakout_probability >= 0.50 THEN '2 - Medium (50-70%)'
    WHEN breakout_probability >= 0.30 THEN '3 - Low (30-50%)'
    ELSE                                   '4 - Very Low (<30%)'
  END AS probability_tier
FROM STAGING.STG_BREAKOUT_PREDICTIONS;

CREATE OR REPLACE TABLE PRODUCTION.FACT_SONG_HISTORY AS
SELECT * FROM STAGING.STG_SONG_HISTORY;

-- Name bridge: maps all artist name variants to a single canonical artist_id
CREATE OR REPLACE TABLE PRODUCTION.BRIDGE_ARTIST_NAMES AS
SELECT artist_id, artist_name_clean AS name_variant FROM STAGING.STG_ARTISTS_MODEL
UNION
SELECT artist_id, alias_name_clean  AS name_variant FROM STAGING.STG_ARTIST_ALIASES
  WHERE alias_name_clean IS NOT NULL;

CREATE OR REPLACE TABLE PRODUCTION.FACT_ARTIST_PREDICTIONS_ENRICHED AS
SELECT
    artist_norm,
    breakout_probability,
    country_code,
    country_name,
    CASE
        WHEN breakout_probability >= 0.70 THEN '1 - High (70%+)'
        WHEN breakout_probability >= 0.50 THEN '2 - Medium (50-70%)'
        WHEN breakout_probability >= 0.30 THEN '3 - Low (30-50%)'
        ELSE                                   '4 - Very Low (<30%)'
    END AS probability_tier
FROM STAGING.STG_ARTIST_PREDICTIONS_ENRICHED
WHERE country_code IS NOT NULL
  AND country_name IS NOT NULL;

-- =============================================================================
-- STEP 7: VIEWS FOR TABLEAU
-- =============================================================================

USE SCHEMA VIEWS;

-- Main leaderboard: predictions enriched with artist metadata
CREATE OR REPLACE VIEW VIEWS.VW_BREAKOUT_LEADERBOARD AS
SELECT
  p.artist_norm,
  p.breakout_probability,
  p.probability_tier,
  a.artist_type,
  a.country_code,
  a.area_name,
  a.start_year,
  a.is_active,
  a.album_count,
  a.single_count,
  a.ep_count,
  a.num_release_groups
FROM PRODUCTION.FACT_BREAKOUT_PREDICTIONS p
LEFT JOIN PRODUCTION.DIM_ARTIST a
  ON p.artist_norm = a.artist_name_clean;

-- Streaming momentum: weekly signals joined to predictions and date spine
CREATE OR REPLACE VIEW VIEWS.VW_ARTIST_MOMENTUM AS
SELECT
  s.artist,
  s.date,
  d.year,
  d.quarter,
  d.month,
  d.month_name,
  s.total_streams,
  s.stream_growth,
  s.rolling_4week_streams,
  s.track_count,
  p.breakout_probability,
  p.probability_tier
FROM PRODUCTION.FACT_SPOTIFY_WEEKLY s
LEFT JOIN PRODUCTION.DIM_DATE d
  ON s.date = d.date_key
LEFT JOIN PRODUCTION.FACT_BREAKOUT_PREDICTIONS p
  ON lower(trim(s.artist)) = p.artist_norm;

-- Billboard chart history with date spine for drill-down
CREATE OR REPLACE VIEW VIEWS.VW_CHART_HISTORY AS
SELECT
  b.title_clean,
  b.performer_clean,
  b.chart_week,
  d.year,
  d.quarter,
  d.month,
  d.month_name,
  b.current_week    AS chart_position,
  b.peak_pos,
  b.wks_on_chart,
  b.first_hot100_week,
  b.total_chart_entries,
  p.breakout_probability,
  p.probability_tier
FROM PRODUCTION.FACT_BILLBOARD_CHART b
LEFT JOIN PRODUCTION.DIM_DATE d
  ON b.chart_week = d.date_key
LEFT JOIN PRODUCTION.FACT_BREAKOUT_PREDICTIONS p
  ON lower(trim(b.performer_clean)) = p.artist_norm;

-- Predictions: demographic context per country
CREATE OR REPLACE VIEW VIEWS.VW_COUNTRY_BREAKOUT AS
SELECT
    country_code,
    country_name,
    COUNT(DISTINCT artist_norm)                                        AS total_artists,
    AVG(breakout_probability)                                          AS avg_breakout_probability,
    MAX(breakout_probability)                                          AS max_breakout_probability,
    MIN(breakout_probability)                                          AS min_breakout_probability,
    SUM(CASE WHEN breakout_probability >= 0.70 THEN 1 ELSE 0 END)     AS high_prob_artists,
    SUM(CASE WHEN breakout_probability >= 0.50
             AND breakout_probability  <  0.70 THEN 1 ELSE 0 END)     AS medium_prob_artists,
    SUM(CASE WHEN breakout_probability >= 0.30
             AND breakout_probability  <  0.50 THEN 1 ELSE 0 END)     AS low_prob_artists,
    SUM(CASE WHEN breakout_probability  <  0.30 THEN 1 ELSE 0 END)    AS very_low_prob_artists,
    -- Dominant tier based on avg — for map coloring
    CASE
        WHEN AVG(breakout_probability) >= 0.55 THEN '1 - High (55%+)'
        WHEN AVG(breakout_probability) >= 0.40 THEN '2 - Medium (40-55%)'
        ELSE                                        '3 - Low (<40%)'
    END AS dominant_tier
FROM PRODUCTION.FACT_ARTIST_PREDICTIONS_ENRICHED
GROUP BY country_code, country_name;




#!/bin/bash

# Google Cloud credentials
export GOOGLE_APPLICATION_CREDENTIALS="$HOME/.config/gcloud/application_default_credentials.json"

# Spark configuration with GCS
SPARK="spark-submit \
--packages com.google.cloud.bigdataoss:gcs-connector:hadoop3-2.2.5 \
--conf spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem \
--conf spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS"
PYTHON=python
SNOWSQL=snowsql

# Spark jobs
SPOTIFY_SPARK=spark/spotify_spark_processing.py
BILLBOARD_SPARK=spark/billboard_spark_processing.py
MUSICBRAINZ_SPARK=spark/musicbrainz_spark_processing.py
CENSUS_SPARK=spark/census_spark_processing.py

# Machine Learning script
ML_SCRIPT=machine_learning/ml_script.py

# Snowflake SQL script
SNOWFLAKE_SQL=snowflake/sql_code.sql

# Rollback (atomicity)
rollback() {
    message "Rolling back pipeline..."
    exit 1
}

message() {
    printf "%50s\n" | tr " " "-"
    printf "$1\n"
    printf "%50s\n" | tr " " "-"
}

check() {
    if [ $? -eq 0 ]; then
        message "$1"
    else
        message "$2"
        rollback
    fi
}

# Run Spark
run_spark_jobs() {

    message "Starting Spark Processing Layer"

    $SPARK $CENSUS_SPARK
    check "Census Spark job completed." "Census Spark job FAILED."

    $SPARK $MUSICBRAINZ_SPARK
    check "MusicBrainz Spark job completed." "MusicBrainz Spark job FAILED."

    $SPARK $SPOTIFY_SPARK
    check "Spotify Spark job completed." "Spotify Spark job FAILED."

    $SPARK $BILLBOARD_SPARK
    check "Billboard Spark job completed." "Billboard Spark job FAILED."

}

# Run Machine Learning
run_ml_model() {

    message "Starting Machine Learning Step"

    $PYTHON $ML_SCRIPT
    check "ML predictions successfully generated." "ML model FAILED."
}

# Run Snowflake
run_snowflake_load() {

    message "Loading Data into Snowflake"

    $SNOWSQL -f $SNOWFLAKE_SQL
    check "Snowflake data load successful." "Snowflake load FAILED."
}

# Pipeline starting message
message "\n\n\nSTARTING PIPELINE...\n\n\n"

# Pipeline Execution
run_spark_jobs
run_ml_model
run_snowflake_load

# Pipeline final message
check "PIPELINE COMPLETE" "PIPELINE FAILED"
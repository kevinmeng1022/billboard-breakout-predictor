from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window

def main():

    spark = SparkSession.builder \
        .appName("billboard_processing") \
        .getOrCreate()

    billboard_df = spark.read.csv(
        "gs://msba405-group4-data/raw/billboard/hot100_monthly_combined.csv",
        header=True,
        inferSchema=True
    )

    billboard_clean = billboard_df \
        .withColumn("chart_week", to_date(col("chart_week"), "M/d/yy")) \
        .withColumn("chart_date", to_date(col("chart_date"), "M/d/yy"))

    billboard_clean = billboard_clean \
        .withColumn("current_week", col("current_week").cast("int")) \
        .withColumn("peak_pos", col("peak_pos").cast("int")) \
        .withColumn("wks_on_chart", col("wks_on_chart").cast("int")) \
        .withColumn(
            "last_week",
            when(col("last_week") == "-", None).otherwise(col("last_week")).cast("int")
        )

    billboard_clean = billboard_clean.withColumn(
        "performer_clean",
        lower(trim(col("performer")))
    )

    billboard_clean = billboard_clean.withColumn(
        "performer_clean",
        regexp_replace(col("performer_clean"), "tyler, the creator", "tyler__the_creator")
    )

    billboard_clean = billboard_clean.withColumn(
        "performer_fixed",
        when(
            col("performer_clean").contains("("),
            regexp_extract(col("performer_clean"), r"\((.*?)\)", 1)
        ).otherwise(col("performer_clean"))
    )

    billboard_clean = billboard_clean.withColumn(
        "performer_fixed",
        regexp_replace("performer_fixed", r" featuring ", ",")
    )

    billboard_clean = billboard_clean.withColumn(
        "performer_fixed",
        regexp_replace("performer_fixed", r" feat\.? ", ",")
    )

    billboard_clean = billboard_clean.withColumn(
        "performer_fixed",
        regexp_replace("performer_fixed", r" & ", ",")
    )

    billboard_clean = billboard_clean.withColumn(
        "performer_fixed",
        regexp_replace("performer_fixed", r" and ", ",")
    )

    billboard_clean = billboard_clean.withColumn(
        "performer_fixed",
        regexp_replace("performer_fixed", r" with ", ",")
    )

    billboard_clean = billboard_clean.withColumn(
        "performer_fixed",
        regexp_replace("performer_fixed", r" x ", ",")
    )

    billboard_split = billboard_clean.withColumn(
        "artist_array",
        split(col("performer_fixed"), ",")
    )

    billboard_exploded = billboard_split.withColumn(
        "artist",
        explode("artist_array")
    )

    billboard_exploded = billboard_exploded.withColumn(
        "artist",
        trim(col("artist"))
    )

    billboard_exploded = billboard_exploded.withColumn(
        "artist",
        regexp_replace(col("artist"), "tyler__the_creator", "tyler, the creator")
    )

    artist_first_appearance = billboard_exploded.groupBy("artist").agg(
        min("chart_week").alias("first_hot100_week"),
        count("*").alias("total_chart_entries"),
        min("current_week").alias("best_chart_rank")
    )

    artist_chart_summary = billboard_exploded.groupBy("artist", "chart_week").agg(
        count("*").alias("songs_on_chart"),
        min("current_week").alias("best_rank_that_week"),
        avg("current_week").alias("avg_rank_that_week")
    )

    billboard_clean = billboard_clean.withColumn(
        "title_clean",
        lower(trim(col("title")))
    )

    billboard_clean = billboard_clean.withColumn(
        "performer_clean",
        lower(trim(col("performer")))
    )

    song_history = billboard_clean.groupBy("title_clean", "performer_clean").agg(
        min("chart_week").alias("first_chart_week"),
        max("chart_week").alias("last_chart_week"),
        min("current_week").alias("best_rank"),
        max("wks_on_chart").alias("max_weeks_on_chart"),
        count("*").alias("chart_entries")
    )

    billboard_clean.write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/billboard_data/billboard_clean")

    artist_first_appearance.write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/billboard_data/artist_first_appearance")

    song_history.write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/billboard_data/song_history")

    artist_chart_summary.write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/billboard_data/artist_chart_summary")

    billboard_exploded.write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/billboard_data/billboard_exploded")

    spark.stop()

if __name__ == "__main__":
    main()
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window

def main():
    spark = SparkSession.builder \
        .appName("spotify_processing") \
        .getOrCreate()

    spotify_df = spark.read.csv(
        "gs://msba405-group4-data/raw/spotify/streaming_data.csv",
        header=True,
        inferSchema=True,
        multiLine=True,
        quote='"',
        escape='"'
    )

    spotify_clean = spotify_df.select(
        "uri",
        "artist_names",
        "rank",
        "weeks_on_chart",
        "streams",
        "date"
    )

    spotify_clean = spotify_clean.withColumn(
        "date",
        to_date(col("date"))
    )

    spotify_split = spotify_clean.withColumn(
        "artist_array",
        split(col("artist_names"), ", ")
    )

    spotify_exploded = spotify_split.withColumn(
        "artist",
        explode(col("artist_array"))
    )

    spotify_exploded = spotify_exploded.withColumn(
        "artist",
        trim(col("artist"))
    )

    artist_week = spotify_exploded.groupBy(
        "artist",
        "date"
    ).agg(
        sum("streams").alias("total_streams"),
        count("uri").alias("track_count"),
        avg("rank").alias("avg_rank")
    )

    window_artist = Window.partitionBy("artist").orderBy("date")

    artist_week = artist_week.withColumn(
        "previous_streams",
        lag("total_streams").over(window_artist)
    )

    artist_week = artist_week.withColumn(
        "stream_growth",
        (col("total_streams") - col("previous_streams")) / col("previous_streams")
    )

    window_4week = Window.partitionBy("artist").orderBy("date").rowsBetween(-3, 0)

    artist_week = artist_week.withColumn(
        "rolling_4week_streams",
        sum("total_streams").over(window_4week)
    )

    artist_week = artist_week.repartition(4)

    artist_week.write.mode("overwrite").parquet(
        "gs://msba405-group4-data/processed/spotify_processed"
    )

    spark.stop()

if __name__ == "__main__":
    main()
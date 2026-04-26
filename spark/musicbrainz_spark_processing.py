from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

def main():

    spark = SparkSession.builder \
        .appName("musicbrainz_processing") \
        .getOrCreate()

    artist_raw = spark.read.json("gs://msba405-group4-data/raw/musicbrainz/artist/artist")
    area_raw = spark.read.json("gs://msba405-group4-data/raw/musicbrainz/area/area")
    release_group_raw = spark.read.json("gs://msba405-group4-data/raw/musicbrainz/release_group/release-group")

    artists_clean = artist_raw.select(
        col("id").alias("artist_id"),
        col("name").alias("artist_name"),
        expr("`sort-name`").alias("sort_name"),
        col("type").alias("artist_type"),
        col("country").alias("country_code"),
        expr("area.id").alias("area_id"),
        expr("area.name").alias("area_name_raw"),
        expr("`begin-area`.name").alias("begin_area_name"),
        expr("`life-span`.begin").alias("start_date_raw"),
        expr("`life-span`.end").alias("end_date_raw"),
        col("disambiguation")
    )

    artists_clean = artists_clean.withColumn(
        "start_year",
        expr("try_cast(substring(start_date_raw,1,4) as int)")
    ).withColumn(
        "end_year",
        expr("try_cast(substring(end_date_raw,1,4) as int)")
    ).withColumn(
        "is_active",
        when(col("end_date_raw").isNull(), lit(1)).otherwise(lit(0))
    ).withColumn(
        "artist_name_clean",
        lower(trim(col("artist_name")))
    ).dropDuplicates(["artist_id"])

    artist_aliases = artist_raw.select(
        col("id").alias("artist_id"),
        col("name").alias("artist_name"),
        explode_outer(col("aliases")).alias("alias_struct")
    )

    artist_aliases = artist_aliases.select(
        "artist_id",
        "artist_name",
        col("alias_struct.name").alias("alias_name"),
        col("alias_struct.locale").alias("alias_locale"),
        col("alias_struct.primary").alias("is_primary_alias"),
        col("alias_struct.type").alias("alias_type")
    ).filter(col("alias_name").isNotNull())

    artist_aliases = artist_aliases.withColumn(
        "alias_name_clean",
        lower(trim(col("alias_name")))
    )

    area_clean = area_raw.select(
        col("id").alias("area_id"),
        col("name").alias("area_name"),
        expr("`sort-name`").alias("area_sort_name"),
        col("type").alias("area_type"),
        concat_ws(",", expr("`iso-3166-1-codes`")).alias("iso_3166_1_codes"),
        concat_ws(",", expr("`iso-3166-2-codes`")).alias("iso_3166_2_codes"),
        col("disambiguation")
    ).dropDuplicates(["area_id"])

    release_groups_clean = release_group_raw.select(
        col("id").alias("release_group_id"),
        col("title").alias("release_group_title"),
        expr("`primary-type`").alias("primary_type"),
        concat_ws(",", expr("`secondary-types`")).alias("secondary_types"),
        expr("`first-release-date`").alias("first_release_date_raw")
    ).dropDuplicates(["release_group_id"])

    release_groups_clean = release_groups_clean.withColumn(
        "first_release_year",
        expr("try_cast(substring(first_release_date_raw,1,4) as int)")
    )
    artist_release_groups = release_group_raw.select(
        col("id").alias("release_group_id"),
        col("title").alias("release_group_title"),
        expr("`primary-type`").alias("primary_type"),
        expr("`first-release-date`").alias("first_release_date_raw"),
        explode_outer(expr("`artist-credit`")).alias("artist_credit_struct")
    )

    artist_release_groups = artist_release_groups.select(
        "release_group_id",
        "release_group_title",
        "primary_type",
        "first_release_date_raw",
        col("artist_credit_struct.artist.id").alias("artist_id"),
        col("artist_credit_struct.artist.name").alias("artist_name_from_release"),
        col("artist_credit_struct.joinphrase").alias("joinphrase")
    ).filter(col("artist_id").isNotNull())

    artist_release_groups = artist_release_groups.withColumn(
        "first_release_year",
        expr("try_cast(substring(first_release_date_raw,1,4) as int)")
    )

    artist_release_summary = artist_release_groups.groupBy("artist_id").agg(
        count_distinct("release_group_id").alias("num_release_groups"),
        min("first_release_year").alias("first_release_year"),
        max("first_release_year").alias("latest_release_year"),
        sum(when(col("primary_type") == "Album", 1).otherwise(0)).alias("album_count"),
        sum(when(col("primary_type") == "Single", 1).otherwise(0)).alias("single_count"),
        sum(when(col("primary_type") == "EP", 1).otherwise(0)).alias("ep_count")
    )

    artists_with_area = artists_clean.join(
        area_clean.select("area_id", "area_name", "area_type", "iso_3166_1_codes", "iso_3166_2_codes"),
        on="area_id",
        how="left"
    )

    artists_enriched = artists_with_area.join(
        artist_release_summary,
        on="artist_id",
        how="left"
    )

    artists_model = artists_enriched.select(
        "artist_id",
        "artist_name",
        "artist_name_clean",
        "artist_type",
        "country_code",
        "area_name",
        "area_type",
        "iso_3166_1_codes",
        "start_year",
        "is_active",
        "num_release_groups",
        "first_release_year",
        "latest_release_year",
        "album_count",
        "single_count",
        "ep_count"
    )

    artists_clean.repartition(1).write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/musicbrainz_data/artists_clean")

    artist_aliases.repartition(1).write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/musicbrainz_data/artist_aliases")

    area_clean.repartition(1).write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/musicbrainz_data/area_clean")

    release_groups_clean.repartition(1).write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/musicbrainz_data/release_groups_clean")

    artist_release_groups.repartition(1).write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/musicbrainz_data/artist_release_groups")

    artist_release_summary.repartition(1).write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/musicbrainz_data/artist_release_summary")

    artists_model.repartition(1).write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/musicbrainz_data/artists_model")

    spark.stop()

if __name__ == "__main__":
    main()
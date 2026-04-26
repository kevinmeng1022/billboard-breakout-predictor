from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

def main():

    spark = SparkSession.builder \
        .appName("census_processing") \
        .getOrCreate()

    census_2022 = spark.read.csv(
        "gs://msba405-group4-data/raw/census/ACSDP1Y2022.DP05.csv",
        header=True,
        inferSchema=False
    ).withColumn("year", lit(2022))

    census_2023 = spark.read.csv(
        "gs://msba405-group4-data/raw/census/ACSDP1Y2023.DP05.csv",
        header=True,
        inferSchema=False
    ).withColumn("year", lit(2023))

    census_2024 = spark.read.csv(
        "gs://msba405-group4-data/raw/census/ACSDP1Y2024.DP05.csv",
        header=True,
        inferSchema=False
    ).withColumn("year", lit(2024))

    census_raw = census_2022.unionByName(census_2023).unionByName(census_2024)

    census_clean = census_raw.withColumn(
        "label_raw",
        col("Label (Grouping)")
    ).withColumn(
        "label_spaces",
        regexp_replace(col("label_raw"), "\u00A0", " ")
    ).withColumn(
        "leading_spaces",
        length(col("label_spaces")) - length(ltrim(col("label_spaces")))
    ).withColumn(
        "label_level",
        (col("leading_spaces") / 4).cast("int")
    ).withColumn(
        "label",
        trim(col("label_spaces"))
    )

    estimate_cols = [c for c in census_clean.columns if c.endswith("!!Estimate")]
    states = [c.replace("!!Estimate", "") for c in estimate_cols]

    stack_parts = []
    for s in states:
        stack_parts.append(f"'{s}', `{s}!!Estimate`, `{s}!!Percent`")

    stack_expr = f"stack({len(states)}, {', '.join(stack_parts)}) as (state, estimate_raw, percent_raw)"

    census_long = census_clean.select(
    "year",
    "label",
    "label_level",
    expr(stack_expr)
)

    # Remove formatting characters
    census_long = census_long.withColumn(
        "estimate_clean",
        regexp_replace(col("estimate_raw"), ",", "")
    ).withColumn(
        "percent_clean",
        regexp_replace(col("percent_raw"), "%", "")
    )

    # Safely convert to numeric (invalid values automatically become NULL)
    census_long = census_long.withColumn(
        "estimate",
        expr("try_cast(estimate_clean as double)")
    ).withColumn(
        "percent",
        expr("try_cast(percent_clean as double)")
    )

    # Keep rows that have at least one valid numeric value
    census_long = census_long.filter(
        col("estimate").isNotNull() | col("percent").isNotNull()
    )

    census_features_base = census_long.filter(
        (col("label") == "Total population") &
        (col("label_level") == 1)
    )

    census_features_base = census_features_base.withColumn(
        "feature_value",
        col("estimate")
    )

    census_state_features = census_features_base.groupBy("year", "state").pivot("label").agg(
        first("feature_value")
    )

    census_state_features = census_state_features \
        .withColumnRenamed("Total population", "total_population")

    census_long.repartition(1).write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/census_data/census_long")

    census_state_features.repartition(1).write \
        .mode("overwrite") \
        .parquet("gs://msba405-group4-data/processed/census_data/census_state_features")

    spark.stop()
    
if __name__ == "__main__":
    main()
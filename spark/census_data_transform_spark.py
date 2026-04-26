from pyspark.sql import SparkSession
from pyspark.sql.functions import lit
from pyspark.sql.functions import col, current_timestamp

def main():
    
    spark = SparkSession.builder \
        .appName("census_data_transform") \
        .getOrCreate()

    df22 = spark.read.csv("gs://msba405-group4-data/raw/census/ACSDP1Y2022.DP05.csv", header=True, inferSchema=True)
    df22 = df22.withColumn("Year", lit(2022))
    df23 = spark.read.csv("gs://msba405-group4-data/raw/census/ACSDP1Y2023.DP05.csv", header=True, inferSchema=True)
    df23 = df23.withColumn("Year", lit(2023))
    df24 = spark.read.csv("gs://msba405-group4-data/raw/census/ACSDP1Y2024.DP05.csv", header=True, inferSchema=True)
    df24 = df24.withColumn("Year", lit(2024))

    processed_df = df22.unionByName(df23).unionByName(df24)


    processed_df.write \
        .mode("append") \
        .option("header", "true") \
        .csv("gs://msba405-group4-data/processed/census_data/")
    
    spark.stop()

if __name__ == "__main__":
    main()
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_date, concat, lit, split, trim, when, size
)

def main():

    spark = SparkSession.builder \
        .appName("Flight Trusted") \
        .getOrCreate()

    print("Reading RAW parquet...")
    df = spark.read.parquet("data/raw/flight_raw.parquet")

    raw_count = df.count()
    print(f"RAW rows: {raw_count}")

    
    print("Cleaning data...")

    df_clean = (
        df.filter(col("arr_flights").isNotNull())
        .na.fill(0, subset=[
            "arr_delay", "carrier_delay", "weather_delay",
            "nas_delay", "security_delay", "late_aircraft_delay"
        ])
        .dropDuplicates()
    )

    temp_split = split(col("airport_name"), ":")

    df_trusted = df_clean.withColumn(
        "flight_date",
        to_date(
            concat(col("year"), lit("-"), col("month"), lit("-01")),
            "yyyy-M-dd"
        )
    ).withColumn(
        "city_part",
        when(size(temp_split) > 0, temp_split.getItem(0))
    ).withColumn(
        "airport_detail",
        when(size(temp_split) > 1, trim(temp_split.getItem(1)))
    )

    
    city_state_split = split(col("city_part"), ",")

    df_trusted = df_trusted.withColumn(
        "origin_city",
        when(size(city_state_split) > 0, trim(city_state_split.getItem(0)))
    ).withColumn(
        "origin_state",
        when(size(city_state_split) > 1, trim(city_state_split.getItem(1)))
    )

    
    df_trusted = df_trusted.drop("city_part")

    df_trusted = df_trusted.withColumn(
        "is_cancelled",
        when(col("arr_cancelled") > 0, 1).otherwise(0)
    )

    df_trusted.cache()

    trusted_count = df_trusted.count()
    print(f"TRUSTED rows after cleaning: {trusted_count}")

    print("Writing trusted parquet...")

    df_trusted.write \
        .mode("overwrite") \
        .parquet("data/trusted/flight_trusted")

    spark.stop()


if __name__ == "__main__":
    main()
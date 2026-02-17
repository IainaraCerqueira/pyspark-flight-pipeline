from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    sum, avg, round, col, when, year, month
)
from pyspark import StorageLevel
import sys
import traceback
import time

def log(msg):
    print(f"[REFINED] {msg}")


def validate_schema(df, required_cols):
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise Exception(f"Missing required columns: {missing}")


def main():

    start = time.time()

    spark = (
        SparkSession.builder
        .appName("Flight Refined Enterprise")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    try: 
        log("Reading TRUSTED layer")
        
        df = spark.read.parquet("data/trusted/flight_trusted")

        
        if df.limit(1).count() == 0:
            raise Exception("Trusted dataset empty")

        validate_schema(df, [
            "carrier_name",
            "arr_flights",
            "arr_del15",
            "arr_cancelled",
            "arr_delay",
            "weather_delay",
            "carrier_delay",
            "flight_date"
        ])

        df = df.repartition(8).persist(StorageLevel.MEMORY_AND_DISK)
        
        rows = df.count()
        log(f"Rows loaded: {rows}")

        log("Building carrier KPI")

        carrier = df.groupBy("carrier_name").agg(
            sum("arr_flights").alias("total_flights"),
            sum("arr_del15").alias("total_delayed"),
            sum("arr_cancelled").alias("total_cancelled"),
            round(avg("arr_delay"), 2).alias("avg_delay_min"),
            sum("weather_delay").alias("weather_delay_min")
        )

        
        carrier = carrier.withColumn(
            "delay_rate_pct",
            when(col("total_flights") > 0,
                 round(col("total_delayed") / col("total_flights") * 100, 2)
                ).otherwise(0)
        )

        
        carrier = carrier.withColumn(
            "cancel_rate_pct",
            when(col("total_flights") > 0,
                 round(col("total_cancelled") / col("total_flights") * 100, 2)
                ).otherwise(0)
        )

        
        carrier = carrier.coalesce(1)

        log("Building monthly trend")

        monthly = df.groupBy("flight_date").agg(
            sum("arr_flights").alias("total_flights"),
            sum("arr_del15").alias("total_delayed"),
            sum("carrier_delay").alias("delay_carrier"),
            sum("weather_delay").alias("delay_weather")
        ).orderBy("flight_date")

        
        monthly = monthly.withColumn("year", year("flight_date"))
        monthly = monthly.withColumn("month", month("flight_date"))

        
        monthly = monthly.coalesce(1)


        log("Saving refined datasets")

        carrier.write.mode("overwrite").parquet(
            "data/refined/kpi_carrier_performance"
        )

        monthly.write.mode("overwrite").parquet(
            "data/refined/kpi_monthly_trend"
        )

        log("REFINED SUCCESS")

        log(f"Execution time: {time.time() - start:.2f} seconds")

    except Exception:
        log("ERROR IN PIPELINE")
        traceback.print_exc()
        sys.exit(1)

    finally:
        spark.stop()

if __name__ == "__main__":
    main()
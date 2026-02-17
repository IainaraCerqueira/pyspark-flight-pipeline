from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType


def main():
    spark = SparkSession.builder.appName("Flight Ingestion").getOrCreate()
    
    schema = StructType([    
        StructField("year", IntegerType(), True),
        StructField("month", IntegerType(), True),
        StructField("carrier", StringType(), True),
        StructField("carrier_name", StringType(), True),
        StructField("airport", StringType(), True),
        StructField("airport_name", StringType(), True),

        StructField("arr_flights", DoubleType(), True),
        StructField("arr_del15", DoubleType(), True),

        StructField("carrier_ct", DoubleType(), True),
        StructField("weather_ct", DoubleType(), True),
        StructField("nas_ct", DoubleType(), True),
        StructField("security_ct", DoubleType(), True),
        StructField("late_aircraft_ct", DoubleType(), True),

        StructField("arr_cancelled", DoubleType(), True),
        StructField("arr_diverted", DoubleType(), True),

        StructField("arr_delay", DoubleType(), True),
        StructField("carrier_delay", DoubleType(), True),
        StructField("weather_delay", DoubleType(), True),
        StructField("nas_delay", DoubleType(), True),
        StructField("security_delay", DoubleType(), True),
        StructField("late_aircraft_delay", DoubleType(), True)
    ])
    

    df =spark.read.csv(
        "data/source/Airline_Delay_Cause.csv",
        header=True,
        schema=schema
    )
    df.printSchema()
    df.write.mode("overwrite").parquet("data/raw/flight_raw.parquet")
    spark.stop()
    
if __name__ == "__main__":
        main()
import os
os.environ['SPARK_LOCAL_HOSTNAME'] = 'localhost'

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, expr, window, sum, count, avg, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType, LongType

# Initialize Spark Session with Kafka and ClickHouse Connectors
spark = SparkSession.builder \
    .appName("NYCTaxiRealTimeStreamProcessor") \
    .master("local[*]") \
    .config(
        "spark.jars.packages", 
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
        "com.clickhouse:clickhouse-jdbc:0.6.0,"
        "org.apache.httpcomponents.client5:httpclient5:5.2.1"
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Define Data Schema matching incoming JSON payload
schema = StructType([
    StructField("vendor_id", IntegerType(), True),
    StructField("pickup_datetime", StringType(), True),
    StructField("dropoff_datetime", StringType(), True),
    StructField("passenger_count", IntegerType(), True),
    StructField("trip_distance", DoubleType(), True),
    StructField("rate_code_id", IntegerType(), True),
    StructField("store_and_fwd_flag", StringType(), True),
    StructField("PULocationID", IntegerType(), True),
    StructField("DOLocationID", IntegerType(), True),
    StructField("payment_type", IntegerType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("extra", DoubleType(), True),
    StructField("mta_tax", DoubleType(), True),
    StructField("tip_amount", DoubleType(), True),
    StructField("tolls_amount", DoubleType(), True),
    StructField("improvement_surcharge", DoubleType(), True),
    StructField("congestion_surcharge", DoubleType(), True),
    StructField("Airport_fee", DoubleType(), True),
    StructField("cbd_congestion_fee", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("event_timestamp", LongType(), True)
])

# Read Stream from Kafka
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092,localhost:9093,localhost:9094") \
    .option("subscribe", "taxi-trips-stream") \
    .option("startingOffsets", "latest") \
    .load()

# Deserialize Data & Apply Watermark
parsed_df = kafka_df \
    .select(from_json(col("value").cast("string"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("pickup_datetime", col("pickup_datetime").cast(TimestampType())) \
    .withColumn("dropoff_datetime", col("dropoff_datetime").cast(TimestampType())) \
    .withWatermark("pickup_datetime", "10 minutes")

# Map raw Spark columns to exact ClickHouse table schema
raw_clickhouse_df = parsed_df \
    .withColumnRenamed("vendor_id", "VendorID") \
    .withColumnRenamed("pickup_datetime", "tpep_pickup_datetime") \
    .withColumnRenamed("dropoff_datetime", "tpep_dropoff_datetime") \
    .withColumnRenamed("rate_code_id", "RatecodeID") \
    .drop("event_timestamp")

# 1. Write Raw Stream Directly to ClickHouse
def write_raw_to_clickhouse(df, batch_id):
    if df.isEmpty():
        return
    df.write \
        .format("jdbc") \
        .option("url", "jdbc:clickhouse://localhost:8123/default") \
        .option("dbtable", "default.yellow_tripdata") \
        .option("driver", "com.clickhouse.jdbc.ClickHouseDriver") \
        .option("user", "default") \
        .option("password", "clickhouse123") \
        .option("isolationLevel", "NONE") \
        .mode("append") \
        .save()

raw_query = raw_clickhouse_df.writeStream \
    .foreachBatch(write_raw_to_clickhouse) \
    .outputMode("append") \
    .start()

# 2. Compute 15-Minute Sliding Window Aggregations
windowed_aggregations = parsed_df \
    .groupBy(
        window(col("pickup_datetime"), "15 minutes", "5 minutes"),
        col("PULocationID")
    ) \
    .agg(
        count("*").alias("total_trips"),
        avg("passenger_count").alias("avg_passenger_count"),
        avg("trip_distance").alias("avg_trip_distance"),
        sum("total_amount").alias("total_revenue"),
        avg("fare_amount").alias("avg_fare_amount"),
        avg("total_amount").alias("avg_total_amount"),
        sum("fare_amount").alias("total_fare_amount"),
        sum("extra").alias("total_extra"),
        sum("mta_tax").alias("total_mta_tax"),
        sum("tip_amount").alias("total_tip_amount"),
        sum("tolls_amount").alias("total_tolls_amount"),
        sum("improvement_surcharge").alias("total_improvement_surcharge"),
        sum("congestion_surcharge").alias("total_congestion_surcharge"),
        sum("Airport_fee").alias("total_airport_fee"),
        sum("cbd_congestion_fee").alias("total_cbd_congestion_fee")
    ) \
    .select(
        col("window.start").alias("window_start"),
        col("PULocationID"),
        col("total_trips"),
        col("avg_passenger_count"),
        col("avg_trip_distance"),
        col("total_revenue"),
        col("avg_fare_amount"),
        col("avg_total_amount"),
        col("total_fare_amount"),
        col("total_extra"),
        col("total_mta_tax"),
        col("total_tip_amount"),
        col("total_tolls_amount"),
        col("total_improvement_surcharge"),
        col("total_congestion_surcharge"),
        col("total_airport_fee"),
        col("total_cbd_congestion_fee"),
        current_timestamp().alias("updated_at")
    )

def write_aggregated_to_clickhouse(df, batch_id):
    if df.isEmpty():
        return
    df.write \
        .format("jdbc") \
        .option("url", "jdbc:clickhouse://localhost:8123/default") \
        .option("dbtable", "default.pickup_hourly_aggregations") \
        .option("driver", "com.clickhouse.jdbc.ClickHouseDriver") \
        .option("user", "default") \
        .option("password", "clickhouse123") \
        .option("isolationLevel", "NONE") \
        .mode("append") \
        .save()

agg_query = windowed_aggregations.writeStream \
    .foreachBatch(write_aggregated_to_clickhouse) \
    .outputMode("append") \
    .start()

spark.streams.awaitAnyTermination()
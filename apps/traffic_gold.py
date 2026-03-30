from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, max, desc

# 1. Initialize Spark Session with Delta support
spark = (SparkSession.builder
    .appName("TrafficGoldLayer")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate())

# Set log level to WARN to hide the "INFO" noise
spark.sparkContext.setLogLevel("WARN")

print("\n" + "="*50)
print("🚀 STARTING GOLD LAYER PROCESSING")
print("="*50)

# 2. Read from the Cleaned Silver Table
# This is the data where "FAST" is 120 and negatives are removed
silver_df = spark.read.format("delta").load("/opt/spark/warehouse/traffic_silver")

# 3. Aggregate: Business Logic
# We group by 'city_zone' to get a high-level overview
gold_df = silver_df.groupBy("city_zone").agg(
    count("vehicle_id").alias("total_vehicles"),
    avg("speed_kmh").alias("avg_speed_kmh"),
    avg("congestion_level").alias("avg_congestion"),
    max("event_timestamp").alias("last_update_time")
)

# 4. Write to Gold Table
# We use overwrite so our dashboard always shows the latest totals
(gold_df.write
    .format("delta")
    .mode("overwrite")
    .save("/opt/spark/warehouse/traffic_gold"))

print("\n" + "="*50)
print("🏆 GOLD LAYER INSIGHTS: TRAFFIC BY ZONE")
print("="*50)

# Show the results sorted by highest congestion
gold_df.orderBy(desc("avg_congestion")).show()

print("✅ Gold Layer saved to /opt/spark/warehouse/traffic_gold")
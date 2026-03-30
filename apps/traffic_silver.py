from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, to_timestamp

# Initialize Spark with Delta Support
spark = SparkSession.builder \
    .appName("TrafficSilverLayer") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# 1. Read the "Dirty" Bronze Data
bronze_df = spark.read.format("delta").load("/opt/spark/warehouse/traffic_bronze")

# 2. The "Cleaning" Logic
# - Convert "FAST" to 120 (Integer)
# - Convert nulls to 0
# - Cast strings to proper Timestamps
silver_df = bronze_df.select(
    "vehicle_id",
    "road_id",
    "city_zone",
    when(col("speed") == "FAST", 120)
    .when(col("speed").isNull(), 0)
    .otherwise(col("speed")).cast("int").alias("speed_kmh"),
    "congestion_level",
    "weather",
    to_timestamp(col("event_time")).alias("event_timestamp"),
    "kafka_receive_time"
)

# 3. Save as a new Delta Table
(silver_df.write
    .format("delta")
    .mode("overwrite") 
    .save("/opt/spark/warehouse/traffic_silver"))

print("✅ Silver Layer Created Successfully!")
silver_df.show(5)
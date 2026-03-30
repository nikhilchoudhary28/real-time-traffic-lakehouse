from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# 1. Spark Session Configuration
# Optimized for Delta Lake and Hive Metastore integration
spark = (
    SparkSession.builder
    .appName("TrafficStreamingBronze")
    # Points to the Spark Master container
    .master("spark://spark-master:7077")
    # Delta Lake Configurations
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    # Hive Metastore connection
    .config("hive.metastore.uris", "thrift://hive-metastore:9083")
    .enableHiveSupport()
    .getOrCreate()
)

# Set log level to WARN to reduce terminal noise
spark.sparkContext.setLogLevel("WARN")

# 2. Kafka Raw Stream
# We connect to the INTERNAL docker name 'kafka' on port 9092
# 2. Kafka Raw Stream
raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "traffic_topic")
    .option("startingOffsets", "earliest") # Changed from 'latest' to catch all data
    .option("failOnDataLoss", "false")      # <--- ADD THIS: Prevents the crash you just saw
    .load()
)

# 3. Data Schema Definition
# We keep speed as StringType initially to catch the "FAST" dirty data
traffic_schema = StructType([
    StructField("vehicle_id", StringType()),
    StructField("road_id", StringType()),
    StructField("city_zone", StringType()),
    StructField("speed", StringType()),
    StructField("congestion_level", IntegerType()),
    StructField("weather", StringType()),
    StructField("event_time", StringType())
])

# 4. Processing Logic
# Convert binary Kafka value to String and parse JSON
parsed_stream = (
    raw_stream.selectExpr("CAST(value AS STRING) as raw_json", "timestamp as kafka_receive_time")
    .withColumn("data", from_json(col("raw_json"), traffic_schema))
    .select("raw_json", "kafka_receive_time", "data.*")
)

# 5. Write to Delta Lake (Bronze)
# This saves the data to your local warehouse folder
bronze_query = (
    parsed_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "/opt/spark/warehouse/chk/traffic_bronze")
    .option("path", "/opt/spark/warehouse/traffic_bronze")
    # Added: Merge schema in case your "Chaos Producer" adds new columns
    .option("mergeSchema", "true") 
    .start()
)

print("Streaming started... Check your warehouse/traffic_bronze folder.")
bronze_query.awaitTermination()
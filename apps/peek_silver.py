from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("PeekSilver") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

print("\n" + "="*50)
print("🧐 PEEKING INTO SILVER LAYER")
print("="*50)

# Read the silver data
df = spark.read.format("delta").load("/opt/spark/warehouse/traffic_silver")

# Show the top 10 rows
df.show(10, truncate=False)

# Specifically check if "FAST" is gone and replaced by 120
print("🔍 Checking if 'FAST' was converted to 120:")
df.filter(df.speed_kmh == 120).show(5)

print("="*50 + "\n")
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "raw-transactions"

SCHEMA = StructType([
    StructField("transaction_id", StringType()),
    StructField("card_id", StringType()),
    StructField("user_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("merchant_category", StringType()),
    StructField("country", StringType()),
    StructField("timestamp", StringType()),
    StructField("is_international", BooleanType()),
    StructField("card_present", BooleanType()),
])

spark = SparkSession.builder \
    .appName("FinStream-Simple") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("\n✅ Spark started! Reading from Kafka...\n")

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

parsed = df.select(
    F.from_json(F.col("value").cast("string"), SCHEMA).alias("data")
).select("data.*") \
 .withColumn("anomaly_flag",
    F.when(F.col("amount") > 500, "🚨 HIGH")
    .when(F.col("amount") > 200, "⚠️  MEDIUM")
    .otherwise("✅ NORMAL"))

query = parsed.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .option("numRows", 10) \
    .trigger(processingTime="10 seconds") \
    .start()

print("🔥 Streaming anomaly detection running!")
print("📊 Open http://localhost:4040 for Spark UI\n")

query.awaitTermination()

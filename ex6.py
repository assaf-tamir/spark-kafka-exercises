from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


# Initialize the Spark session
spark = SparkSession \
    .builder \
    .master("local[*]") \
    .appName("AlertDetection") \
    .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2') \
    .getOrCreate()


# Read enriched events from Kafka
kafka_events = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "course-kafka:9092") \
    .option("subscribe", "samples-enriched") \
    .option("startingOffsets", "earliest") \
    .load() \
    .select(F.col("value").cast("string").alias("value"))


# Parse the fields used by the alert conditions
alert_schema = T.StructType([
    T.StructField("speed", T.IntegerType()),
    T.StructField("expected_gear", T.IntegerType()),
    T.StructField("gear", T.IntegerType()),
    T.StructField("rpm", T.IntegerType()),
])

enriched_events = kafka_events.withColumn("event", F.from_json("value", alert_schema))


# Keep the original JSON when any alert condition is true
alerts = enriched_events.filter(
    (F.col("event.speed") > 120)
    | (F.col("event.expected_gear") != F.col("event.gear"))
    | (F.col("event.rpm") > 6000)
).select("value")


# Publish the alerts and track the input offsets in a separate checkpoint
query = alerts.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "course-kafka:9092") \
    .option("topic", "alert-data") \
    .option("checkpointLocation", "data/checkpoints/alert_detection/") \
    .outputMode("append") \
    .start()

query.awaitTermination()

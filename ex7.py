from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


# Initialize the Spark session
spark = SparkSession \
    .builder \
    .master("local[*]") \
    .appName("AlertCounter") \
    .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2') \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()


# Read alerts from both topics, including anomaly-alerts when it becomes available
kafka_alerts = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "course-kafka:9092") \
    .option("subscribePattern", "^(anomaly-alerts|alert-data)$") \
    .option("startingOffsets", "earliest") \
    .load()


# Decode the alert fields and use the Kafka timestamp when event_time is missing
alert_schema = T.StructType([
    T.StructField("event_time", T.StringType()),
    T.StructField("color_name", T.StringType()),
    T.StructField("color", T.StringType()),
    T.StructField("speed", T.IntegerType()),
    T.StructField("gear", T.IntegerType()),
    T.StructField("rpm", T.IntegerType()),
])

decoded_alerts = kafka_alerts.select(
    F.from_json(F.col("value").cast("string"), alert_schema).alias("alert"),
    F.col("timestamp").alias("kafka_time"),
).filter(F.col("alert").isNotNull())

alerts = decoded_alerts.select(
    F.coalesce(F.to_timestamp("alert.event_time"), F.col("kafka_time")).alias("event_time"),
    F.lower(F.trim(F.coalesce("alert.color_name", "alert.color"))).alias("color"),
    "alert.speed",
    "alert.gear",
    "alert.rpm",
)


# Aggregate 15-minute event-time windows that advance one minute at a time
counts = alerts \
    .withWatermark("event_time", "15 minutes") \
    .groupBy(F.window("event_time", "15 minutes", "1 minute")) \
    .agg(
        F.count("*").alias("num_of_rows"),
        F.count(F.when(F.col("color") == "black", 1)).alias("num_of_black"),
        F.count(F.when(F.col("color") == "white", 1)).alias("num_of_white"),
        F.count(F.when(F.col("color") == "silver", 1)).alias("num_of_silver"),
        F.max("speed").alias("maximum_speed"),
        F.max("gear").alias("maximum_gear"),
        F.max("rpm").alias("maximum_rpm"),
    )

summary = counts.select(
    F.col("window.start").alias("window_start"),
    F.col("window.end").alias("window_end"),
    "num_of_rows",
    "num_of_black",
    "num_of_white",
    "num_of_silver",
    "maximum_speed",
    "maximum_gear",
    "maximum_rpm",
)


# Print updated windows to the console
query = summary.writeStream \
    .format("console") \
    .option("checkpointLocation", "data/checkpoints/alert_counter/") \
    .option("truncate", "false") \
    .outputMode("update") \
    .start()

query.awaitTermination()

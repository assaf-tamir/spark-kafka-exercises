from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


# Initialize the Spark session
spark = SparkSession \
    .builder \
    .master("local[*]") \
    .appName("DataEnrichment") \
    .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2') \
    .getOrCreate()


# Load the local Parquet dimensions and assemble the car details
cars = spark.read.parquet("data/dims/cars/")

car_models = spark.read.parquet("data/dims/car_models/").select(
    "model_id",
    F.col("car_brand").alias("brand_name"),
    F.col("car_model").alias("model_name"),
)
car_colors = spark.read.parquet("data/dims/car_colors/")

car_details = cars \
    .join(car_models, on="model_id", how="left") \
    .join(car_colors, on="color_id", how="left") \
    .select("car_id", "driver_id", "brand_name", "model_name", "color_name")


# Read and decode the JSON events from Kafka
event_schema = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("car_id", T.IntegerType()),
    T.StructField("speed", T.IntegerType()),
    T.StructField("rpm", T.IntegerType()),
    T.StructField("gear", T.IntegerType()),
])

kafka_events = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "course-kafka:9092") \
    .option("subscribe", "sensors-sample") \
    .option("startingOffsets", "earliest") \
    .load()

sensor_events = kafka_events \
    .select(F.from_json(F.col("value").cast("string"), event_schema).alias("event")) \
    .select("event.*")


# Enrich each event and calculate the expected gear
enriched_events = sensor_events \
    .join(car_details, on="car_id", how="left") \
    .withColumn("expected_gear", F.round(F.col("speed") / 30).cast("int"))

kafka_output = enriched_events.select(
    F.to_json(F.struct("*"), options={"ignoreNullFields": "false"}).alias("value")
)


# Publish the enriched JSON events and save Kafka offsets locally
query = kafka_output.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "course-kafka:9092") \
    .option("topic", "samples-enriched") \
    .option("checkpointLocation", "data/checkpoints/data_enrichment/") \
    .outputMode("append") \
    .start()

query.awaitTermination()

import json
import random
import signal
from datetime import datetime, timezone
from time import sleep
from uuid import uuid4

from kafka import KafkaProducer
from pyspark.sql import SparkSession


def stop_generator(_signum, _frame):
    raise SystemExit(0)


# Initialize the Spark session
spark = SparkSession \
    .builder \
    .master("local[*]") \
    .appName("DataGenerator") \
    .getOrCreate()


# Read the car IDs from local Parquet
cars = spark.read.parquet("data/dims/cars/")
car_id_rows = cars.select("car_id").collect()
car_ids = [row.car_id for row in car_id_rows]
spark.stop()

# Handle Ctrl+C after Spark has stopped.
signal.signal(signal.SIGINT, stop_generator)


# Configure the Kafka producer to send JSON
producer = KafkaProducer(
    bootstrap_servers="course-kafka:9092",
    value_serializer=lambda event: json.dumps(event).encode("utf-8"),
)


# Generate and publish one sensor event per car in each round
while True:
    event_time = datetime.now(timezone.utc).isoformat()

    for car_id in car_ids:
        event = {
            "event_id": str(uuid4()),
            "event_time": event_time,
            "car_id": car_id,
            "speed": random.randint(0, 200),
            "rpm": random.randint(0, 8000),
            "gear": random.randint(1, 7),
        }
        producer.send("sensors-sample", value=event)

    sleep(1)

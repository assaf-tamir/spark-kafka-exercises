import random

from pyspark.sql import SparkSession
from pyspark.sql import types as T


schema = T.StructType([
    T.StructField("car_id", T.IntegerType(), nullable=False),
    T.StructField("driver_id", T.IntegerType(), nullable=False),
    T.StructField("model_id", T.IntegerType(), nullable=False),
    T.StructField("color_id", T.IntegerType(), nullable=False),
])

car_ids = random.sample(range(1_000_000, 10_000_000), k=20)
rows = []
for car_id in car_ids:
    driver_id = random.randint(100_000_000, 999_999_999)
    model_id = random.randint(1, 7)
    color_id = random.randint(1, 7)
    rows.append((car_id, driver_id, model_id, color_id))

spark = SparkSession.builder.master("local[*]").appName("CarsGenerator").getOrCreate()

cars = spark.createDataFrame(rows, schema=schema)
cars.write.parquet('data/dims/cars/', mode='overwrite')

spark.stop()

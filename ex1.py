from pyspark.sql import SparkSession
from pyspark.sql import types as T


schema = T.StructType([
    T.StructField("model_id", T.IntegerType(), nullable=False),
    T.StructField("car_brand", T.StringType(), nullable=False),
    T.StructField("car_model", T.StringType(), nullable=False),
])
rows = [
    (1, "Mazda", "3"),
    (2, "Mazda", "6"),
    (3, "Toyota", "Corolla"),
    (4, "Hyundai", "i20"),
    (5, "Kia", "Sportage"),
    (6, "Kia", "Rio"),
    (7, "Kia", "Picanto"),
]

spark = SparkSession.builder.master("local[*]").appName("ModelCreation").getOrCreate()

car_models = spark.createDataFrame(rows, schema=schema)
car_models.write.parquet('data/dims/car_models/', mode='overwrite')

spark.stop()
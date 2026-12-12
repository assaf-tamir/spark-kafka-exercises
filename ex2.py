from pyspark.sql import SparkSession
from pyspark.sql import types as T


schema = T.StructType([
    T.StructField("color_id", T.IntegerType(), nullable=False),
    T.StructField("color_name", T.StringType(), nullable=False),
])
rows = [
    (1, "Black"),
    (2, "Red"),
    (3, "Gray"),
    (4, "White"),
    (5, "Green"),
    (6, "Blue"),
    (7, "Pink"),
]

spark = SparkSession.builder.master("local[*]").appName("ColorCreation").getOrCreate()

car_colors = spark.createDataFrame(rows, schema=schema)
car_colors.write.parquet('data/dims/car_colors/', mode='overwrite')

spark.stop()

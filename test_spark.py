from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("ShopFlowTest")
    .getOrCreate()
)

data = [
    (1, "Sreeja"),
    (2, "Rahul"),
    (3, "Priya")
]

columns = ["id", "name"]

df = spark.createDataFrame(data, columns)

df.show()

print("Spark is working successfully!")

spark.stop()
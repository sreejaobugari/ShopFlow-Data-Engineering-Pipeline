from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("ShopFlowProductsIngestion")
    .getOrCreate()
)

products_df = (
    spark.read
    .option("multiLine", True)
    .json("data/products.json")
)

print("Products Data:")
products_df.show(truncate=False)

print("Total Products:", products_df.count())

products_df.printSchema()

spark.stop()

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("ShopFlowCustomers")
    .getOrCreate()
)

customers_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("data/customers.csv")
)

print("Customers Data:")

customers_df.show()

print("Total Customers:", customers_df.count())

customers_df.printSchema()

spark.stop()
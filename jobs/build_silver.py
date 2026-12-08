from pyspark.sql import functions as F
from pyspark.sql.window import Window
from spark_config import create_spark_session

spark = create_spark_session("ShopFlowSilver")

# Read Bronze tables
orders = spark.read.format("delta").load("bronze/orders")
customers = spark.read.format("delta").load("bronze/customers")
products = spark.read.format("delta").load("bronze/products")

# Validate orders
valid_statuses = ["placed", "shipped", "delivered", "cancelled"]

valid_orders = orders.filter(
    F.col("order_id").isNotNull()
    & F.col("customer_id").isNotNull()
    & F.col("product_id").isNotNull()
    & F.col("amount").isNotNull()
    & (F.col("amount") >= 0)
    & F.col("status").isin(valid_statuses)
    & F.col("updated_at").isNotNull()
)

# Keep the latest record for each order
window = Window.partitionBy("order_id").orderBy(
    F.col("updated_at").desc(),
    F.col("order_ts").desc()
)

clean_orders = (
    valid_orders
    .withColumn("row_num", F.row_number().over(window))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# Clean customers and products
clean_customers = customers.dropDuplicates(["customer_id"])
clean_products = products.dropDuplicates(["product_id"])

# Save Silver Delta tables
clean_orders.write.format("delta").mode("overwrite").save(
    "silver/orders"
)

clean_customers.write.format("delta").mode("overwrite").save(
    "silver/customers"
)

clean_products.write.format("delta").mode("overwrite").save(
    "silver/products"
)

print("Silver Layer Created Successfully!")

print("Orders:", clean_orders.count())
print("Customers:", clean_customers.count())
print("Products:", clean_products.count())

spark.stop()
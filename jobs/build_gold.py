from pyspark.sql import functions as F
from spark_config import create_spark_session

spark = create_spark_session("ShopFlowGold")

# Read Silver tables
orders = spark.read.format("delta").load("silver/orders")
customers = spark.read.format("delta").load("silver/customers")
products = spark.read.format("delta").load("silver/products")

# Join orders with customers and products
sales = (
    orders
    .join(customers, "customer_id", "inner")
    .join(products, "product_id", "inner")
)

# Exclude cancelled orders
sales = sales.filter(F.col("status") != "cancelled")

# Daily Sales Report
daily_sales = (
    sales
    .withColumn("order_date", F.to_date("order_ts"))
    .groupBy("order_date", "city", "category")
    .agg(
        F.sum("amount").alias("total_revenue"),
        F.count("order_id").alias("total_orders"),
        F.countDistinct("customer_id").alias("total_customers")
    )
)

# Customer 360 Report
customer_360 = (
    sales
    .groupBy("customer_id", "customer_name", "city")
    .agg(
        F.count("order_id").alias("total_orders"),
        F.sum("amount").alias("lifetime_value")
    )
)

# Save Gold Delta tables
daily_sales.write.format("delta").mode("overwrite").save(
    "gold/daily_sales"
)

customer_360.write.format("delta").mode("overwrite").save(
    "gold/customer_360"
)

print("Gold Layer Created Successfully!")

print("\nDaily Sales Report:")
daily_sales.show(truncate=False)

print("\nCustomer 360 Report:")
customer_360.show(truncate=False)

spark.stop()
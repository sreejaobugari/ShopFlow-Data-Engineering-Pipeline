from pyspark.sql import functions as F
from spark_config import create_spark_session

spark = create_spark_session("ShopFlowDataQuality")

# Read Silver tables
orders = spark.read.format("delta").load("silver/orders")
customers = spark.read.format("delta").load("silver/customers")
products = spark.read.format("delta").load("silver/products")

errors = []

# Check 1: Null order IDs
null_orders = orders.filter(
    F.col("order_id").isNull()
).count()

if null_orders > 0:
    errors.append(f"Null order IDs: {null_orders}")

# Check 2: Duplicate orders
duplicate_orders = (
    orders.groupBy("order_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

if duplicate_orders > 0:
    errors.append(f"Duplicate order IDs: {duplicate_orders}")

# Check 3: Negative amounts
negative_amounts = orders.filter(
    F.col("amount") < 0
).count()

if negative_amounts > 0:
    errors.append(f"Negative amounts: {negative_amounts}")

# Check 4: Invalid statuses
valid_statuses = [
    "placed",
    "shipped",
    "delivered",
    "cancelled"
]

invalid_statuses = orders.filter(
    F.col("status").isNull()
    | ~F.col("status").isin(valid_statuses)
).count()

if invalid_statuses > 0:
    errors.append(f"Invalid statuses: {invalid_statuses}")

# Check 5: Missing customer references
missing_customers = (
    orders.join(
        customers.select("customer_id"),
        "customer_id",
        "left_anti"
    ).count()
)

if missing_customers > 0:
    errors.append(f"Missing customer references: {missing_customers}")

# Check 6: Missing product references
missing_products = (
    orders.join(
        products.select("product_id"),
        "product_id",
        "left_anti"
    ).count()
)

if missing_products > 0:
    errors.append(f"Missing product references: {missing_products}")

# Display results
if errors:
    print("DATA QUALITY CHECKS FAILED!")

    for error in errors:
        print(error)

    spark.stop()
    raise SystemExit(1)

else:
    print("All Data Quality Checks Passed!")

    print("Total Orders:", orders.count())
    print("Total Customers:", customers.count())
    print("Total Products:", products.count())

spark.stop()
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from spark_config import create_spark_session

spark = create_spark_session("ShopFlowIncremental")

# Read orders from Bronze
orders = spark.read.format("delta").load("bronze/orders")

# Validate incoming orders
valid_statuses = ["placed", "shipped", "delivered", "cancelled"]

orders = orders.filter(
    F.col("order_id").isNotNull()
    & F.col("customer_id").isNotNull()
    & F.col("product_id").isNotNull()
    & F.col("amount").isNotNull()
    & (F.col("amount") >= 0)
    & F.col("status").isin(valid_statuses)
    & F.col("updated_at").isNotNull()
)

# Keep latest version of each order
window = Window.partitionBy("order_id").orderBy(
    F.col("updated_at").desc(),
    F.col("order_ts").desc()
)

latest_orders = (
    orders
    .withColumn("row_num", F.row_number().over(window))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# Load existing Silver Delta table
silver_orders = DeltaTable.forPath(spark, "silver/orders")

# Insert new records and update changed records
(
    silver_orders.alias("target")
    .merge(
        latest_orders.alias("source"),
        "target.order_id = source.order_id"
    )
    .whenMatchedUpdateAll(
        condition="source.updated_at > target.updated_at"
    )
    .whenNotMatchedInsertAll()
    .execute()
)

print("Incremental Orders MERGE Completed!")

print(
    "Total Silver Orders:",
    spark.read.format("delta").load("silver/orders").count()
)

spark.stop()
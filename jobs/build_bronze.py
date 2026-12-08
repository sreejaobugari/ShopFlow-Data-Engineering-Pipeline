import os
from dotenv import load_dotenv
from spark_config import create_spark_session

# Load database credentials
load_dotenv()

# Create Spark session
spark = create_spark_session("ShopFlowBronze")

# PostgreSQL connection details
db_host = os.getenv("DB_HOST")
db_port = os.getenv("DB_PORT")
db_name = os.getenv("DB_NAME")
db_user = os.getenv("DB_USER")
db_password = os.getenv("DB_PASSWORD")

jdbc_url = (
    f"jdbc:postgresql://{db_host}:{db_port}/{db_name}"
)

# Read orders from PostgreSQL
orders_df = (
    spark.read
    .format("jdbc")
    .option("url", jdbc_url)
    .option("dbtable", "orders")
    .option("user", db_user)
    .option("password", db_password)
    .option("driver", "org.postgresql.Driver")
    .load()
)

# Read customers CSV
customers_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("data/customers.csv")
)

# Read products JSON
products_df = (
    spark.read
    .option("multiLine", True)
    .json("data/products.json")
)

# Create Bronze folder
os.makedirs("bronze", exist_ok=True)

# Store orders in Delta format
orders_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("bronze/orders")

# Store customers in Delta format
customers_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("bronze/customers")

# Store products in Delta format
products_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("bronze/products")

print("Bronze Layer Created Successfully!")

print("Orders:", orders_df.count())
print("Customers:", customers_df.count())
print("Products:", products_df.count())

spark.stop()
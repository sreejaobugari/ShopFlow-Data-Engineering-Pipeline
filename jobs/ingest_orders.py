from pyspark.sql import SparkSession
from dotenv import load_dotenv
import os

# Load database credentials
load_dotenv()

# Create Spark session
spark = (
    SparkSession.builder
    .appName("ShopFlowOrdersIngestion")
    .config(
        "spark.jars.packages",
        "org.postgresql:postgresql:42.7.4"
    )
    .getOrCreate()
)

# PostgreSQL connection
db_host = os.getenv("DB_HOST")
db_port = os.getenv("DB_PORT")
db_name = os.getenv("DB_NAME")
db_user = os.getenv("DB_USER")
db_password = os.getenv("DB_PASSWORD")

jdbc_url = (
    f"jdbc:postgresql://{db_host}:{db_port}/{db_name}"
)

# Read orders table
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

print("Orders Data:")

orders_df.show(truncate=False)

print("Total Orders:", orders_df.count())

print("Orders Schema:")

orders_df.printSchema()

spark.stop()
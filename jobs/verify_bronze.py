from spark_config import create_spark_session

spark = create_spark_session("VerifyBronze")

tables = ["orders", "customers", "products"]

for table in tables:

    df = spark.read.format("delta").load(
        f"bronze/{table}"
    )

    print(f"\nBronze {table.upper()}")

    df.show(truncate=False)

    print("Total Records:", df.count())

spark.stop()
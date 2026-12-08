from spark_config import create_spark_session

spark = create_spark_session("VerifySilver")

for table in ["orders", "customers", "products"]:

    df = spark.read.format("delta").load(
        f"silver/{table}"
    )

    print(f"\nSilver {table.upper()}")

    df.show(truncate=False)

    print("Total Records:", df.count())

spark.stop()
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, to_date, current_timestamp, expr
)

def write_json(df, output_path):
    df.write.mode("overwrite").option("multiline", "true").json(output_path)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("silver_transform_sales").getOrCreate()

    # Use the REAL bronze path
    BRONZE = "gs://retailsales-project/bronze"
    SILVER = "gs://retailsales-project/silver"

    # -----------------------------------
    # 1. Load Bronze Data (NO strict schema)
    # -----------------------------------
    sales_df = spark.read.parquet(f"{BRONZE}/sales/*")
    products_df = spark.read.parquet(f"{BRONZE}/products/*")
    customers_df = spark.read.parquet(f"{BRONZE}/customers/*")

    # -----------------------------------
    # 2. Clean & validate sales (NO schema rebuild)
    # -----------------------------------
    # Remove bad records
    bad_df = sales_df.filter(
        col("customer_id").isNull() |
        col("product_id").isNull() |
        col("quantity").isNull() |
        col("unit_price").isNull() |
        col("transaction_timestamp").isNull()
    )

    write_json(bad_df, f"{SILVER}/bad_records/sales")

    sales_df = sales_df.subtract(bad_df)

    # Deduplicate
    sales_df = sales_df.dropDuplicates(["transaction_id", "transaction_timestamp"])

    # -----------------------------------
    # 3. JOIN WITH DIMENSIONS (explicit selections)
    # -----------------------------------
    joined_df = (
        sales_df.alias("s")
        .join(products_df.alias("p"), col("s.product_id") == col("p.product_id"), "left")
        .join(customers_df.alias("c"), col("s.customer_id") == col("c.customer_id"), "left")
        .select(
            # Sales
            col("s.transaction_id"),
            col("s.customer_id"),
            col("s.product_id"),
            col("s.store_id"),
            col("s.quantity"),
            col("s.unit_price").alias("sales_unit_price"),
            col("s.discount"),
            col("s.payment_method"),
            col("s.transaction_timestamp"),

            # Product
            col("p.category"),
            col("p.brand"),
            col("p.cost_price"),

            # Customer
            col("c.first_name"),
            col("c.last_name"),
            col("c.loyalty_status"),
        )
    )

    # -----------------------------------
    # 4. Derived metrics
    # -----------------------------------
    final_df = joined_df.withColumn(
        "sales_amount", expr("quantity * sales_unit_price - discount")
    ).withColumn(
        "margin", expr("sales_amount - cost_price")
    ).withColumn(
        "dt", to_date(col("transaction_timestamp"))
    ).withColumn(
        "ingestion_ts", current_timestamp()
    )

    # -----------------------------------
    # 5. Write partitioned JSON
    # -----------------------------------
    dt_values = final_df.select("dt").distinct().collect()

    for row in dt_values:
        dt_str = row["dt"].strftime("%Y-%m-%d")
        write_json(
            final_df.filter(col("dt") == row["dt"]),
            f"{SILVER}/sales/dt={dt_str}"
        )

    spark.stop()

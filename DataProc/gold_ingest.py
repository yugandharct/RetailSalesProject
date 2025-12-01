from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum, countDistinct, min, max, to_date, row_number
)
from pyspark.sql.window import Window


def write_to_bq(df, table_name):
    df.write \
        .format("bigquery") \
        .option("table", f"retail_gold.{table_name}") \
        .option("temporaryGcsBucket", "retailsales-project") \
        .mode("overwrite") \
        .save()


if __name__ == "__main__":

    spark = (
        SparkSession.builder
        .appName("gold_ingestion")
        .getOrCreate()
    )

    # Path to Silver JSON output
    SILVER = "gs://retailsales-project/silver/sales/*/*.json"

    # Load Silver data
    df = spark.read.option("multiline", "true").json(SILVER)

    # Ensure dt is proper date type
    df = df.withColumn("dt", to_date(col("dt")))

    # -----------------------------------------------------
    # 1. GOLD: DAILY SALES 
    # -----------------------------------------------------
    gold_daily_sales = (
        df.groupBy("dt", "store_id")
        .agg(
            countDistinct("transaction_id").alias("total_transactions"),
            sum("quantity").alias("total_quantity"),
            sum("sales_amount").alias("total_sales_amount"),
            sum("margin").alias("total_margin"),
            (sum("sales_amount") / countDistinct("transaction_id")).alias("avg_order_value")
        )
    )

    write_to_bq(gold_daily_sales, "gold_daily_sales")

    # -----------------------------------------------------
    # 2. GOLD: PRODUCT PERFORMANCE
    # -----------------------------------------------------
    gold_product_performance = (
        df.groupBy("product_id", "brand", "category")
        .agg(
            sum("quantity").alias("total_quantity"),
            sum("sales_amount").alias("total_sales_amount"),
            sum("margin").alias("total_margin"),
            countDistinct("customer_id").alias("unique_customers"),
            min("dt").alias("first_sale_date"),
            max("dt").alias("last_sale_date")
        )
    )

    write_to_bq(gold_product_performance, "gold_product_performance")

    # -----------------------------------------------------
    # 3. GOLD: CUSTOMER KPIs
    # -----------------------------------------------------
    customer_pref = (
        df.groupBy("customer_id", "category")
        .agg(sum("sales_amount").alias("category_spend"))
    )

    w = Window.partitionBy("customer_id").orderBy(col("category_spend").desc())

    customer_pref = (
        customer_pref
        .withColumn("rn", row_number().over(w))
        .filter(col("rn") == 1)
        .select(
            "customer_id",
            col("category").alias("favorite_category")
        )
    )

    base_customer_kpi = (
        df.groupBy("customer_id", "first_name", "last_name", "loyalty_status")
        .agg(
            countDistinct("transaction_id").alias("total_orders"),
            sum("sales_amount").alias("total_spend"),
            (sum("sales_amount") / countDistinct("transaction_id")).alias("avg_order_value"),
            min("dt").alias("first_purchase"),
            max("dt").alias("last_purchase")
        )
    )

    gold_customer_kpis = base_customer_kpi.join(customer_pref, "customer_id", "left")

    write_to_bq(gold_customer_kpis, "gold_customer_kpis")

    spark.stop()

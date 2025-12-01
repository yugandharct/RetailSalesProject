from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, to_date, col

def bronze_ingest(input_path, output_path, data_type):

    spark = SparkSession.builder \
        .appName(f"bronze_ingest_{data_type}") \
        .getOrCreate()

    print(f"Reading {data_type} from: {input_path}")

    # Read raw CSV
    df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(input_path)

    # Add metadata
    df = df.withColumn("ingestion_ts", current_timestamp()) \
           .withColumn("source_file", lit(input_path)) \
           .withColumn("data_type", lit(data_type)) \
           .withColumn("dt", to_date(current_timestamp()))

    output = f"{output_path}/dt={df.limit(1).collect()[0]['dt']}"

    print(f"Writing bronze data to: {output}")

    df.write \
      .mode("overwrite") \
      .option("header", "true") \
      .parquet(output)

    spark.stop()


if __name__ == "__main__":

    BASE_IN = "gs://retailsales-project/landing"
    BASE_OUT = "gs://retailsales-project/bronze"

    bronze_ingest(f"{BASE_IN}/products/products.csv",  f"{BASE_OUT}/products", "products")
    bronze_ingest(f"{BASE_IN}/customers/customers.csv", f"{BASE_OUT}/customers", "customers")
    bronze_ingest(f"{BASE_IN}/sales/sales_data.csv",    f"{BASE_OUT}/sales", "sales")


from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    regexp_replace,
    to_date,
    date_format,
    sum as spark_sum,
    avg,
    count
)

spark = SparkSession.builder \
    .appName("Iowa Liquor ML Prepare Monthly") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Biar shuffle-nya tidak terlalu banyak untuk cluster laptop
spark.conf.set("spark.sql.shuffle.partitions", "12")

input_path = "hdfs://namenode:9000/data/uas/input/Iowa_Liquor_Sales.csv"
output_path = "hdfs://namenode:9000/data/uas/output/iowa_monthly_sales"

df = spark.read.csv(
    input_path,
    header=True,
    inferSchema=False
)

print("=== DATA BERHASIL DIBACA DARI HDFS ===")
print("Jumlah kolom:", len(df.columns))
print("Contoh kolom:", df.columns[:10])

df_clean = df.select(
    "Date",
    "State Bottle Retail",
    "Bottles Sold",
    "Sale (Dollars)",
    "Volume Sold (Liters)"
)

df_clean = df_clean.withColumn(
    "Date",
    to_date(col("Date"), "MM/dd/yyyy")
).withColumn(
    "State Bottle Retail",
    regexp_replace(col("State Bottle Retail"), "[$,]", "").cast("double")
).withColumn(
    "Bottles Sold",
    col("Bottles Sold").cast("double")
).withColumn(
    "Sale (Dollars)",
    regexp_replace(col("Sale (Dollars)"), "[$,]", "").cast("double")
).withColumn(
    "Volume Sold (Liters)",
    col("Volume Sold (Liters)").cast("double")
)

df_clean = df_clean.dropna()

monthly_sales = df_clean.withColumn(
    "Year_Month",
    date_format(col("Date"), "yyyy-MM")
).groupBy(
    "Year_Month"
).agg(
    spark_sum("Sale (Dollars)").alias("Total_Sales"),
    spark_sum("Bottles Sold").alias("Total_Bottles"),
    spark_sum("Volume Sold (Liters)").alias("Total_Volume_Liters"),
    avg("State Bottle Retail").alias("Average_Retail_Price"),
    count("Sale (Dollars)").alias("Total_Transactions")
).orderBy(
    "Year_Month"
)

print("=== DATASET BULANAN UNTUK MACHINE LEARNING ===")
monthly_sales.show(30, truncate=False)

monthly_sales.coalesce(1).write.mode("overwrite").option("header", True).csv(output_path)

print("Output disimpan di:", output_path)

spark.stop()
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace, sum as spark_sum, count

spark = SparkSession.builder \
    .appName("Iowa Liquor Summary") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

input_path = "hdfs://namenode:9000/data/uas/input/Iowa_Liquor_Sales.csv"
output_path = "hdfs://namenode:9000/data/uas/output/iowa_summary"

df = spark.read.csv(
    input_path,
    header=True,
    inferSchema=False
)

df_clean = df.withColumn(
    "Sale_Clean",
    regexp_replace(col("Sale (Dollars)"), "[$,]", "").cast("double")
)

summary = df_clean.groupBy("Category Name") \
    .agg(
        count("*").alias("jumlah_transaksi"),
        spark_sum("Sale_Clean").alias("total_penjualan")
    ) \
    .orderBy(col("total_penjualan").desc())

print("=== HASIL SUMMARY PENJUALAN PER KATEGORI ===")
summary.show(20, truncate=False)

summary.write.mode("overwrite").option("header", True).csv(output_path)

print("Output disimpan di:", output_path)

spark.stop()

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace, sum as spark_sum, count

spark = SparkSession.builder \
    .appName("UAS Iowa Liquor Sales") \
    .getOrCreate()

input_path = "hdfs://namenode:9000/data/uas/input/Iowa_Liquor_Sales.csv"
output_path = "hdfs://namenode:9000/data/uas/output/iowa_summary"

df = spark.read.csv(input_path, header=True, inferSchema=True)

print("=== SCHEMA ===")
df.printSchema()

print("=== JUMLAH BARIS ===")
print(df.count())

# Bersihin kolom uang Sale (Dollars), biasanya bentuknya "$123.45"
df_clean = df.withColumn(
    "sale_dollars_clean",
    regexp_replace(col("Sale (Dollars)"), "[$,]", "").cast("double")
)

summary = df_clean.groupBy("Category Name") \
    .agg(
        count("*").alias("jumlah_transaksi"),
        spark_sum("sale_dollars_clean").alias("total_penjualan")
    ) \
    .orderBy(col("total_penjualan").desc())

summary.show(20, truncate=False)

summary.write.mode("overwrite").csv(output_path, header=True)

spark.stop()
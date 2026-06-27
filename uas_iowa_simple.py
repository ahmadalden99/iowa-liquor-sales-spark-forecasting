from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Test Baca Iowa CSV Simple") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

input_path = "hdfs://namenode:9000/data/uas/input/Iowa_Liquor_Sales.csv"

df = spark.read \
    .option("header", True) \
    .option("inferSchema", False) \
    .csv(input_path)

print("=== BERHASIL BACA FILE ===")
print("Jumlah kolom:", len(df.columns))
print("Nama kolom:")
print(df.columns)

print("Contoh 5 baris:")
df.show(5, truncate=False)

spark.stop()

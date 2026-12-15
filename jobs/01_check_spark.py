"""Menguji koneksi Spark standalone dengan HDFS sebelum cleaning."""
from common import BASE, session

spark = session("Uji-Koneksi-Spark-HDFS")

# Membaca contoh data mentah dari HDFS.
df = spark.read.option("header", True).csv(f"{BASE}/raw/flights.csv")
df.show(3, truncate=False)
assert len(df.columns) == 31, df.columns

# Menguji penulisan dan pembacaan Parquet (data uji, bukan data analisis).
spark.range(3).write.mode("overwrite").parquet(f"{BASE}/output/spark_smoke")
assert spark.read.parquet(f"{BASE}/output/spark_smoke").count() == 3
print("BERHASIL: Spark dapat membaca CSV dan menulis Parquet ke HDFS.")
spark.stop()

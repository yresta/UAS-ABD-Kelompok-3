"""Bonus: menyimpan ringkasan batch Spark ke Cassandra."""
from common import BASE, session

spark = session("Cassandra-Batch-Penerbangan")
perf = spark.read.parquet(f"{BASE}/output/airline_performance")

# Menyesuaikan tipe numerik Spark SQL dengan tipe double pada Cassandra.
for c in ["delay_pct", "cancel_pct", "mean_late_minutes"]:
    perf = perf.withColumn(c, perf[c].cast("double"))

# Primary key maskapai memungkinkan pembaruan hasil tanpa baris ganda.
(
    perf.write.format("org.apache.spark.sql.cassandra")
    .mode("append")
    .options(keyspace="uas_flight", table="airline_batch")
    .save()
)
print("Jumlah baris hasil batch:", perf.count())
spark.stop()

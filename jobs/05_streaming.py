"""Streaming Kafka dan Cassandra."""
import argparse
from common import BASE, pct, session
from pyspark.sql import functions as F, types as T

p = argparse.ArgumentParser(description="Simulasi streaming penerbangan historis")
p.add_argument("--topic", default="flights-2015")
p.add_argument("--run-id", default="demo1")
p.add_argument("--available-now", action="store_true")
a = p.parse_args()
spark = session("Streaming-Penerbangan")

# 1. Mendefinisikan skema event JSON (7 field, termasuk timestamp).
schema = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("timestamp", T.StringType()),
    T.StructField("airline", T.StringType()),
    T.StructField("cancelled", T.IntegerType()),
    T.StructField("departure_delay", T.IntegerType()),
    T.StructField("origin", T.StringType()),
    T.StructField("destination", T.StringType()),
])

# 2. Membaca event Kafka secara streaming dan mengubah JSON menjadi kolom.
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", a.topic)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 25000)
    .load()
)
events = (
    raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
    .select("e.*")
    .withColumn("event_time", F.to_timestamp("timestamp"))
    .filter(
        F.col("event_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("airline").isNotNull()
        & F.col("cancelled").isin(0, 1)
    )
)
eligible = (F.col("cancelled") == 0) & F.col("departure_delay").isNotNull()
late = eligible & (F.col("departure_delay") >= 15)

# 3. Agregasi per jam dan maskapai berdasarkan waktu event historis.
# Jam lokal diperlakukan sebagai satu sumbu waktu simulasi, bukan UTC aktual.
# Watermark longgar mencegah data historis lintas partisi mudah terbuang.
summary = (
    events.withWatermark("event_time", "366 days")
    .groupBy(F.window("event_time", "1 hour"), F.col("airline").alias("airline_code"))
    .agg(
        F.count("*").alias("scheduled"),
        F.sum("cancelled").cast("long").alias("cancelled"),
        F.sum(eligible.cast("long")).alias("eligible"),
        F.sum(F.when(late, 1).otherwise(0)).alias("delayed"),
        F.sum(F.when(late, F.col("departure_delay")).otherwise(0)).alias("late_minutes"),
    )
    .select(
        "airline_code", F.to_date("window.start").alias("flight_day"),
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "scheduled", "cancelled", "eligible", "delayed", "late_minutes",
    )
    .withColumn("delay_pct", pct(F.col("delayed"), F.col("eligible")).cast("double"))
)


# 4. Menyimpan hasil setiap microbatch ke Cassandra.
def write_batch(batch, batch_id):
    """Menulis snapshot agregat; primary key yang sama diperbarui."""
    batch.persist()
    try:
        rows = batch.count()
        if rows:
            (
                batch.write.format("org.apache.spark.sql.cassandra")
                .mode("append")
                .options(keyspace="uas_flight", table="airline_hourly")
                .save()
            )
            batch.orderBy("airline_code", "window_start").show(5, truncate=False)
        print(f"Batch {batch_id}: {rows} baris agregat diperbarui", flush=True)
    finally:
        batch.unpersist()


# 5. Menjalankan query dengan checkpoint HDFS untuk pemulihan progres.
writer = (
    summary.writeStream.outputMode("update")
    .foreachBatch(write_batch)
    .option("checkpointLocation", f"{BASE}/checkpoint/{a.run_id}")
)
if a.available_now:
    writer = writer.trigger(availableNow=True)
else:
    writer = writer.trigger(processingTime="5 seconds")
query = writer.start()
try:
    query.awaitTermination()
finally:
    print("Progres terakhir:", query.recentProgress, flush=True)
    spark.stop()

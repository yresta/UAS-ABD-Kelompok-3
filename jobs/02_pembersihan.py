"""Adaptasi contoh pembersihan Spark pada panduan UAS, halaman 6."""
from common import BASE, COLS, CAUSES, TEXT, session, save_result
from pyspark.sql import functions as F
from pyspark import StorageLevel

spark = session("Pembersihan-Data-Penerbangan")

# 1. Membaca data mentah dan memeriksa struktur kolom.
raw = (
    spark.read.option("header", True).option("mode", "FAILFAST")
    .csv(f"{BASE}/raw/flights.csv")
)
assert raw.columns == COLS, f"Kolom tidak sesuai: {raw.columns}"
raw.printSchema()
raw_count = raw.count()
print("Jumlah baris mentah:", raw_count)

# 2. Merapikan teks dan mengubah tipe data numerik.
# Kode bandara, nomor penerbangan dan jam tetap dalam bentuk string.
df = raw.select(*[F.trim(F.col(c)).alias(c) for c in COLS])
for c in COLS:
    if c not in TEXT:
        df = df.withColumn(c, F.col(c).cast("int"))

# 3. Menghapus duplikat seluruh kolom, bukan hanya nomor penerbangan.
# Cache di disk agar penghitungan ulang tidak membebani RAM.
df = df.dropDuplicates(COLS).persist(StorageLevel.DISK_ONLY)
dedup_count = df.count()

# 4. Menangani data utama yang kosong atau tidak wajar.
df = df.withColumn(
    "flight_date",
    F.to_date(F.format_string("%04d-%02d-%02d", "YEAR", "MONTH", "DAY"), "yyyy-MM-dd"),
)
valid = df.filter(
    (F.col("YEAR") == 2015)
    & F.col("flight_date").isNotNull()
    & F.col("AIRLINE").rlike("^[A-Z0-9]{2,3}$")
    & F.col("CANCELLED").isin(0, 1)
    & F.col("DIVERTED").isin(0, 1)
)

# Nilai delay negatif berarti berangkat/tiba lebih awal: tetap valid.
# Null pada penerbangan batal tidak diisi nol atau dibuang seluruhnya.
# Jarak, durasi, dan menit penyebab negatif tidak wajar: ubah menjadi null.
for c in [
    "DISTANCE", "TAXI_OUT", "TAXI_IN", "SCHEDULED_TIME", "ELAPSED_TIME",
    "AIR_TIME", *CAUSES,
]:
    valid = valid.withColumn(c, F.when(F.col(c) >= 0, F.col(c)))

# 5. Membentuk fitur waktu dan indikator untuk pertanyaan bisnis.
clock = F.lpad(F.col("SCHEDULED_DEPARTURE"), 4, "0")
valid = valid.withColumn(
    "scheduled_hour",
    F.when(clock == "2400", F.lit(0)).when(
        clock.rlike("^([01][0-9]|2[0-3])[0-5][0-9]$"),
        F.substring(clock, 1, 2).cast("int"),
    ),
)
# Senin=1 hingga Minggu=7; jam 2400 dianggap jam 00 pada heatmap.
valid = valid.withColumn("calendar_dow", F.pmod(F.dayofweek("flight_date") + 5, 7) + 1)
valid = valid.withColumn(
    "dep_eligible", (F.col("CANCELLED") == 0) & F.col("DEPARTURE_DELAY").isNotNull()
)
valid = valid.withColumn(
    "dep_delayed", F.when(F.col("dep_eligible"), (F.col("DEPARTURE_DELAY") >= 15).cast("int"))
)
valid = valid.withColumn(
    "arr_eligible",
    (F.col("CANCELLED") == 0) & (F.col("DIVERTED") == 0) & F.col("ARRIVAL_DELAY").isNotNull(),
)
# Kode bandara numerik tetap disimpan, tetapi tidak dipakai pada peringkat rute IATA.
valid = valid.withColumn(
    "route_iata",
    F.coalesce(
        F.col("ORIGIN_AIRPORT").rlike("^[A-Z]{3}$")
        & F.col("DESTINATION_AIRPORT").rlike("^[A-Z]{3}$"),
        F.lit(False),
    ),
)

# 6. Menyimpan data bersih dalam format Parquet di HDFS.
valid.write.mode("overwrite").parquet(f"{BASE}/clean/flights")
df.unpersist()
clean = spark.read.parquet(f"{BASE}/clean/flights")
clean_count = clean.count()

# 7. Mendokumentasikan kualitas data sebelum dan sesudah pembersihan.
metrics = [
    ("raw_rows", raw_count),
    ("after_exact_dedup", dedup_count),
    ("duplicate_rows_removed", raw_count - dedup_count),
    ("invalid_key_rows_removed", dedup_count - clean_count),
    ("clean_rows", clean_count),
]
q = clean.agg(
    F.sum("CANCELLED").alias("cancelled"),
    F.sum(F.col("dep_eligible").cast("long")).alias("eligible"),
    F.sum((~F.col("route_iata")).cast("long")).alias("non_iata"),
    F.sum(F.col("DEPARTURE_DELAY").isNull().cast("long")).alias("missing_dep_delay"),
    F.sum((F.col("DEPARTURE_DELAY") < 0).cast("long")).alias("early_departure"),
).first()
metrics += [(k, int(v or 0)) for k, v in q.asDict().items()]
save_result(spark.createDataFrame(metrics, "metric string, value long"), "quality")

nulls = clean.agg(*[
    F.sum(F.col(c).isNull().cast("long")).alias(c) for c in COLS
]).first().asDict()
save_result(
    spark.createDataFrame(
        [(k, int(v or 0)) for k, v in nulls.items()],
        "column_name string, null_count long",
    ),
    "null_profile",
)
for k, v in metrics:
    print(k, v)
spark.stop()

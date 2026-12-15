"""Analisis DataFrame dan Spark SQL."""
from common import BASE, CAUSES, pct, session, save_result
from pyspark.sql import functions as F

spark = session("Analisis-Batch-Penerbangan")
df = spark.read.parquet(f"{BASE}/clean/flights")


def agg(keys):
    """Menghitung indikator keterlambatan dan pembatalan per kelompok."""
    # Penyebut delay hanya keberangkatan tidak batal dengan delay tercatat.
    s = df.groupBy(*keys).agg(
        F.count("*").alias("scheduled"),
        F.sum("CANCELLED").alias("cancelled"),
        F.sum(F.col("dep_eligible").cast("long")).alias("eligible"),
        F.sum(F.coalesce("dep_delayed", F.lit(0))).alias("delayed"),
        F.round(
            F.avg(F.when(F.col("dep_delayed") == 1, F.col("DEPARTURE_DELAY"))), 4
        ).alias("mean_late_minutes"),
    )
    return (
        s.withColumn("delay_pct", pct(F.col("delayed"), F.col("eligible")))
        .withColumn("cancel_pct", pct(F.col("cancelled"), F.col("scheduled")))
    )


# 1. Performa maskapai: Spark SQL dan penggabungan tabel referensi.
df.createOrReplaceTempView("flights")
airlines = (
    spark.read.option("header", True).csv(f"{BASE}/raw/airlines.csv")
    .select(F.col("IATA_CODE").alias("code"), F.col("AIRLINE").alias("airline_name"))
    .dropDuplicates(["code"])
)
airlines.createOrReplaceTempView("airlines")
perf = spark.sql("""
    WITH a AS (
        SELECT AIRLINE AS airline_code,
               COUNT(*) AS scheduled,
               SUM(CANCELLED) AS cancelled,
               SUM(CASE WHEN dep_eligible THEN 1 ELSE 0 END) AS eligible,
               SUM(COALESCE(dep_delayed, 0)) AS delayed,
               ROUND(AVG(CASE WHEN dep_delayed = 1 THEN DEPARTURE_DELAY END), 4)
                   AS mean_late_minutes
        FROM flights
        GROUP BY AIRLINE
    )
    SELECT a.*,
           COALESCE(b.airline_name, a.airline_code) AS airline_name,
           CASE WHEN eligible > 0 THEN ROUND(100.0 * delayed / eligible, 4) END
               AS delay_pct,
           ROUND(100.0 * cancelled / scheduled, 4) AS cancel_pct
    FROM a LEFT JOIN airlines b ON a.airline_code = b.code
""")
save_result(perf, "airline_performance")

# 2. Risiko berdasarkan hari dan jam keberangkatan terjadwal (waktu lokal).
heat = agg(["calendar_dow", "scheduled_hour"]).filter(
    F.col("scheduled_hour").isNotNull() & (F.col("eligible") > 0)
)
save_result(heat, "time_risk")

# 3. Komponen penyebab keterlambatan kedatangan yang tercatat.
# Gunakan penerbangan tiba terlambat >= 15 menit dan tidak dialihkan.
# Null berarti tidak tercatat, bukan otomatis nol.
late = df.filter(F.col("arr_eligible") & (F.col("ARRIVAL_DELAY") >= 15))
reported = late.filter(F.greatest(*[F.col(c) for c in CAUSES]).isNotNull())
summary = reported.agg(
    *[F.sum(c).alias(c) for c in CAUSES],
    *[F.count(c).alias(c + "_n") for c in CAUSES],
).first().asDict()
cause = spark.createDataFrame(
    [(c, int(summary[c]) if summary[c] is not None else None,
      int(summary[c + "_n"])) for c in CAUSES],
    "cause string, reported_minutes long, observed_rows long",
)
save_result(cause, "delay_causes")
save_result(
    spark.createDataFrame(
        [("arrival_delayed_rows", late.count()),
         ("rows_with_any_reported_cause", reported.count())],
        "metric string, value long",
    ),
    "cause_coverage",
)

# 4. Rute IATA dengan risiko tinggi (minimal 500 keberangkatan teramati).
# ID bandara numerik tidak disamakan dengan kode IATA.
routes = (
    df.filter(F.col("route_iata"))
    .groupBy("ORIGIN_AIRPORT", "DESTINATION_AIRPORT")
    .agg(
        F.count("*").alias("scheduled"),
        F.sum(F.col("dep_eligible").cast("long")).alias("eligible"),
        F.sum(F.coalesce("dep_delayed", F.lit(0))).alias("delayed"),
    )
    .withColumn("delay_pct", pct(F.col("delayed"), F.col("eligible")))
    .filter(F.col("eligible") >= 500)
    .orderBy(F.desc("delay_pct"), F.desc("eligible"), "ORIGIN_AIRPORT", "DESTINATION_AIRPORT")
)
save_result(routes.limit(20), "route_risk")

# 5. Tren bulanan keterlambatan, pembatalan dan alasan pembatalan.
monthly = agg(["MONTH"])
save_result(monthly, "monthly_trends")
can = df.filter(F.col("CANCELLED") == 1).withColumn(
    "reason",
    F.when(F.col("CANCELLATION_REASON") == "A", "Maskapai")
    .when(F.col("CANCELLATION_REASON") == "B", "Cuaca")
    .when(F.col("CANCELLATION_REASON") == "C", "Sistem penerbangan nasional")
    .when(F.col("CANCELLATION_REASON") == "D", "Keamanan")
    .otherwise("Tidak diketahui"),
)
save_result(can.groupBy("reason").count(), "cancellation_causes")
save_result(agg([]), "overall_kpi")

# Menampilkan ringkasan untuk pemeriksaan di terminal.
perf.orderBy(F.desc("delay_pct")).show(20, truncate=False)
monthly.orderBy("MONTH").show(12)
spark.stop()

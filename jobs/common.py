"""Konfigurasi dan fungsi yang digunakan bersama oleh job Spark."""
from pyspark.sql import SparkSession, functions as F

# Alamat HDFS.
BASE = "hdfs://namenode:8020/user/hadoop"
COLS = (
    "YEAR MONTH DAY DAY_OF_WEEK AIRLINE FLIGHT_NUMBER TAIL_NUMBER "
    "ORIGIN_AIRPORT DESTINATION_AIRPORT SCHEDULED_DEPARTURE DEPARTURE_TIME "
    "DEPARTURE_DELAY TAXI_OUT WHEELS_OFF SCHEDULED_TIME ELAPSED_TIME "
    "AIR_TIME DISTANCE WHEELS_ON TAXI_IN SCHEDULED_ARRIVAL ARRIVAL_TIME "
    "ARRIVAL_DELAY DIVERTED CANCELLED CANCELLATION_REASON AIR_SYSTEM_DELAY "
    "SECURITY_DELAY AIRLINE_DELAY LATE_AIRCRAFT_DELAY WEATHER_DELAY"
).split()

# Lima komponen menit keterlambatan kedatangan.
CAUSES = [
    "AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY",
    "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY",
]

# Kolom kode dan jam tetap string agar angka nol di depan tidak hilang.
TEXT = {
    "AIRLINE", "FLIGHT_NUMBER", "TAIL_NUMBER", "ORIGIN_AIRPORT",
    "DESTINATION_AIRPORT", "CANCELLATION_REASON", "SCHEDULED_DEPARTURE",
    "DEPARTURE_TIME", "WHEELS_OFF", "WHEELS_ON", "SCHEDULED_ARRIVAL",
    "ARRIVAL_TIME",
}


def session(name):
    """Membuat sesi Spark sesuai konfigurasi spark-submit."""
    return SparkSession.builder.appName(name).getOrCreate()


def pct(n, d):
    """Menghitung persentase; null jika penyebut nol."""
    return F.when(d > 0, F.round(100.0 * n / d, 4))


def save_result(df, name):
    """Menyimpan Parquet ke HDFS dan CSV ringkasan untuk visualisasi."""
    df.write.mode("overwrite").parquet(f"{BASE}/output/{name}")
    (
        df.coalesce(1).write.mode("overwrite")
        .option("header", True).csv(f"{BASE}/output/csv/{name}")
    )

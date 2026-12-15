-- Acuan: panduan UAS halaman 8–9.
-- Keyspace dan tabel disesuaikan dengan pola kueri penerbangan.
CREATE KEYSPACE IF NOT EXISTS uas_flight WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
-- Hasil batch: satu baris per maskapai.
CREATE TABLE IF NOT EXISTS uas_flight.airline_batch (
  airline_code text PRIMARY KEY, airline_name text, scheduled bigint, cancelled bigint,
  eligible bigint, delayed bigint, delay_pct double, cancel_pct double, mean_late_minutes double
);
-- Hasil streaming: partisi maskapai dan tanggal, urut berdasarkan waktu.
CREATE TABLE IF NOT EXISTS uas_flight.airline_hourly (
  airline_code text, flight_day date, window_start timestamp, window_end timestamp,
  scheduled bigint, cancelled bigint, eligible bigint, delayed bigint, late_minutes bigint, delay_pct double,
  PRIMARY KEY ((airline_code, flight_day), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);

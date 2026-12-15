#!/usr/bin/env bash
set -euo pipefail

# Memasukkan tiga CSV asli ke HDFS.
BASE=/user/hadoop
hdfs dfsadmin -safemode wait
for f in flights.csv airlines.csv airports.csv; do
  test -s "/data/$f" || { echo "File /data/$f tidak ditemukan" >&2; exit 1; }
done
hdfs dfs -mkdir -p "$BASE/raw" "$BASE/clean" "$BASE/output" "$BASE/checkpoint"
for f in flights.csv airlines.csv airports.csv; do
  hdfs dfs -put -f "/data/$f" "$BASE/raw/$f"
done
hdfs dfs -ls -h "$BASE/raw"
hdfs dfs -du -h "$BASE/raw"

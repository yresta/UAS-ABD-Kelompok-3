#!/usr/bin/env bash
set -euo pipefail

# Menjalankan Hadoop Streaming di YARN pada dataset asli.
BASE=/user/hadoop
OUT=$BASE/output/mapreduce_airline
JAR=/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar
test -f "$JAR"
hdfs dfs -test -e "$BASE/raw/flights.csv"

# Hapus hanya hasil MapReduce lama karena Hadoop mensyaratkan output baru.
if hdfs dfs -test -e "$OUT"; then
  hdfs dfs -rm -r "$OUT"
fi
hadoop jar "$JAR" \
  -D mapreduce.job.name=Flight-Departure-Performance \
  -D mapreduce.job.reduces=1 \
  -files /opt/flight-mr/mapper.py,/opt/flight-mr/reducer.py \
  -input "$BASE/raw/flights.csv" \
  -output "$OUT" \
  -mapper 'python3 mapper.py' \
  -reducer 'python3 reducer.py'
hdfs dfs -cat "$OUT/part-*"

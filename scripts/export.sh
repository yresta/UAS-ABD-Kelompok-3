#!/usr/bin/env bash
set -euo pipefail

# Mengambil hasil agregasi HDFS untuk visualisasi lokal.
rm -rf /tmp/flight-export
mkdir -p /tmp/flight-export
hdfs dfs -get /user/hadoop/output/csv /tmp/flight-export/csv
hdfs dfs -get /user/hadoop/output/mapreduce_airline /tmp/flight-export/mapreduce_airline
ls -R /tmp/flight-export

#!/usr/bin/env bash
set -euo pipefail

# Spark standalone.
# Batasi resource agar cocok untuk laptop dan jalankan satu job pada satu waktu.
/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --driver-memory 1g \
  --executor-memory 1g \
  --executor-cores 2 \
  --total-executor-cores 2 \
  --conf spark.driver.host=spark-master \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.sql.shuffle.partitions=16 \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  "$@"

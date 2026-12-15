#!/usr/bin/env bash
set -euo pipefail

# Mengirim minimal 100.000 event secara bertahap ke Kafka.
TOPIC=${1:-flights-2015}
FILE=/data/events.jsonl
BATCH=10000
COUNT=$(wc -l < "$FILE")
if [ "$COUNT" -lt 100000 ]; then echo 'Diperlukan minimal 100000 event asli' >&2; exit 1; fi
# Kirim setiap baris sekali. Jalankan hanya sekali untuk topic baru.
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
split -l "$BATCH" "$FILE" "$TMP/part-"
SENT=0
for f in "$TMP"/part-*; do
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$TOPIC" --producer-property acks=all < "$f"
  SENT=$((SENT+$(wc -l < "$f")))
  echo "Terkirim $SENT / $COUNT event"
  sleep 1
done
/opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic "$TOPIC" --time -1

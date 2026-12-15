"""Memetakan baris penerbangan menjadi pasangan key-value per maskapai."""
import csv
import re
import sys

# Hadoop Streaming meneruskan baris CSV melalui stdin.
for row in csv.reader(sys.stdin):
    if not row or row[0] == "YEAR":
        continue
    # Validasi struktur 31 kolom, kode maskapai dan status pembatalan.
    if (
        len(row) != 31
        or not re.fullmatch(r"[A-Z0-9]{2,3}", row[4])
        or row[24] not in ("0", "1")
    ):
        print("reporter:counter:FlightQuality,InvalidRecord,1", file=sys.stderr)
        continue

    airline, cancelled = row[4], int(row[24])
    eligible = delayed = late_minutes = 0
    if not cancelled:
        try:
            delay = int(row[11])
            eligible = 1
            delayed = int(delay >= 15)
            late_minutes = delay if delayed else 0
        except ValueError:
            # Delay kosong tidak dianggap tepat waktu.
            pass

    # Key: maskapai. Value: jumlah, batal, layak, terlambat, menit terlambat.
    print(f"{airline}\t1\t{cancelled}\t{eligible}\t{delayed}\t{late_minutes}")

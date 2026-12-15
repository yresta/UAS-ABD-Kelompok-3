"""Menggabungkan keluaran mapper yang sudah diurutkan berdasarkan maskapai."""
import sys


def emit(key, sums):
    """Menghitung persentase dan rata-rata untuk satu maskapai."""
    scheduled, cancelled, eligible, delayed, minutes = sums
    rate = f"{100 * delayed / eligible:.4f}" if eligible else "NA"
    mean = f"{minutes / delayed:.4f}" if delayed else "NA"
    print(f"{key}\t{scheduled}\t{cancelled}\t{eligible}\t{delayed}\t{rate}\t{mean}")


key = None
sums = [0] * 5
for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    if len(parts) != 6:
        continue
    current = parts[0]
    try:
        vals = [int(v) for v in parts[1:]]
    except ValueError:
        continue
    # Saat key berganti, keluarkan hasil maskapai sebelumnya.
    if key is not None and current != key:
        emit(key, sums)
        sums = [0] * 5
    key = current
    sums = [a + b for a, b in zip(sums, vals)]
if key is not None:
    emit(key, sums)

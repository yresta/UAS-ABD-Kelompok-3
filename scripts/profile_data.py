"""Memeriksa ukuran, jumlah baris, kolom dan SHA-256 dataset asli."""
import csv
import hashlib
import json
from pathlib import Path

result = {}
for name in ["flights.csv", "airlines.csv", "airports.csv"]:
    p = Path("data") / name
    # Hash membantu memastikan file sumber tidak berubah.
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    with p.open(encoding="utf-8-sig", newline="") as f:
        r = csv.reader(f)
        columns = next(r)
        rows = sum(1 for _ in r)
    result[name] = {
        "rows": rows,
        "columns": len(columns),
        "bytes": p.stat().st_size,
        "sha256": h.hexdigest(),
        "header": columns,
    }
print(json.dumps(result, indent=2))

# Ketentuan minimal volume dan kolom.
assert result["flights.csv"]["rows"] >= 1_000_000 or result["flights.csv"]["bytes"] >= 500_000_000
assert result["flights.csv"]["columns"] >= 5
Path("output").mkdir(exist_ok=True)
Path("output/dataset_profile.json").write_text(
    json.dumps(result, indent=2), encoding="utf-8"
)

"""Membuat enam grafik dari hasil agregasi Spark yang sebenarnya."""
import argparse
from pathlib import Path
import pandas as pd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

p = argparse.ArgumentParser()
p.add_argument("--input", default="output/flight-export/csv")
p.add_argument("--output", default="output/figures")
args = p.parse_args()
root = Path(args.input)
out = Path(args.output)
out.mkdir(parents=True, exist_ok=True)


def read(name):
    """Membaca part CSV hasil ekspor Spark."""
    files = sorted((root / name).glob("part-*.csv"))
    if not files:
        raise FileNotFoundError(f"{name}: ekspor CSV Spark terlebih dahulu")
    return pd.concat([pd.read_csv(f) for f in files], ignore_index=True)


def save(fig, name):
    """Menyimpan gambar dan menutup figure agar hemat memori."""
    fig.tight_layout()
    fig.savefig(out / f"{name}.png", dpi=180, bbox_inches="tight")
    plt.close(fig)


# 1. Persentase keterlambatan maskapai.
a = read("airline_performance").dropna(subset=["delay_pct"]).sort_values("delay_pct")
fig, ax = plt.subplots(figsize=(9, 6))
ax.barh(a["airline_code"], a["delay_pct"])
ax.set(
    xlabel="Keberangkatan terlambat ≥15 menit (%)", ylabel="Kode maskapai",
    title="Performa keterlambatan maskapai (2015)",
)
save(fig, "01_maskapai")

# 2. Peta panas hari dan jam keberangkatan.
h = read("time_risk").pivot(
    index="calendar_dow", columns="scheduled_hour", values="delay_pct"
).reindex(index=range(1, 8), columns=range(24))
fig, ax = plt.subplots(figsize=(11, 4))
im = ax.imshow(h, aspect="auto", interpolation="nearest")
ax.set_xticks(range(24))
ax.set_yticks(range(7), ["Sen", "Sel", "Rab", "Kam", "Jum", "Sab", "Min"])
ax.set(xlabel="Jam keberangkatan terjadwal (lokal)",
       title="Risiko keterlambatan berdasarkan hari dan jam")
fig.colorbar(im, ax=ax, label="Terlambat (%)")
save(fig, "02_heatmap_waktu")

# 3. Menit keterlambatan kedatangan yang tercatat, ditampilkan dalam jam.
labels = {
    "AIR_SYSTEM_DELAY": "Sistem penerbangan", "SECURITY_DELAY": "Keamanan",
    "AIRLINE_DELAY": "Maskapai", "LATE_AIRCRAFT_DELAY": "Pesawat datang terlambat",
    "WEATHER_DELAY": "Cuaca",
}
c = read("delay_causes").dropna(subset=["reported_minutes"]).sort_values("reported_minutes")
fig, ax = plt.subplots(figsize=(9, 4.5))
ax.barh(c["cause"].map(labels), c["reported_minutes"] / 60)
ax.set(xlabel="Jam keterlambatan tercatat", title="Komponen penyebab keterlambatan kedatangan")
save(fig, "03_penyebab")

# 4. Lima belas rute dengan risiko tertinggi.
r = read("route_risk").sort_values("delay_pct").tail(15)
fig, ax = plt.subplots(figsize=(9, 6))
ax.barh(r["ORIGIN_AIRPORT"] + "–" + r["DESTINATION_AIRPORT"], r["delay_pct"])
ax.set(xlabel="Terlambat (%)", title="15 rute berisiko tertinggi (≥500 observasi; kode IATA)")
save(fig, "04_rute")

# 5. Tren bulanan keterlambatan dan pembatalan.
m = read("monthly_trends").sort_values("MONTH")
fig, ax = plt.subplots(figsize=(9, 4.5))
ax.plot(m["MONTH"], m["delay_pct"], marker="o", label="Keterlambatan")
ax.plot(m["MONTH"], m["cancel_pct"], marker="s", label="Pembatalan")
ax.set(xticks=range(1, 13), xlabel="Bulan", ylabel="Persentase (%)",
       title="Tren operasional bulanan 2015")
ax.legend()
save(fig, "05_tren")

# 6. Alasan pembatalan penerbangan.
cc = read("cancellation_causes").sort_values("count")
fig, ax = plt.subplots(figsize=(8, 4))
ax.barh(cc["reason"], cc["count"])
ax.set(xlabel="Jumlah penerbangan dibatalkan", title="Alasan pembatalan penerbangan")
save(fig, "06_pembatalan")

# Cetak indikator dan cakupan data untuk interpretasi hasil.
for name in ["quality", "overall_kpi", "cause_coverage"]:
    print("\n" + name)
    print(read(name).to_string(index=False))
print(f"Grafik disimpan di {out}")

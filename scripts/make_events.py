"""Membentuk event JSON Lines dari baris asli yang unik untuk replay Kafka."""
import argparse
import csv
import json
import re
from datetime import datetime, timedelta
from pathlib import Path


def make_events(src, dest, n):
    """Memilih n baris asli valid dan mengurutkannya berdasarkan jadwal."""
    events = []
    seen = set()
    with open(src, encoding="utf-8-sig", newline="") as f:
        for idx, r in enumerate(csv.DictReader(f), 1):
            try:
                if (
                    not re.fullmatch(r"[A-Z0-9]{2,3}", r["AIRLINE"])
                    or r["CANCELLED"] not in ("0", "1")
                ):
                    continue
                date = datetime(int(r["YEAR"]), int(r["MONTH"]), int(r["DAY"]))
                if date.year != 2015:
                    continue
                clock = int(r["SCHEDULED_DEPARTURE"])
                hour, minute = divmod(clock, 100)
                if clock == 2400:
                    stamp = date + timedelta(days=1)
                elif 0 <= hour < 24 and 0 <= minute < 60:
                    stamp = date + timedelta(hours=hour, minutes=minute)
                else:
                    continue
                # Mencegah penggandaan baris sumber.
                key = tuple(r.values())
                if key in seen:
                    continue
                delay = int(r["DEPARTURE_DELAY"]) if r["DEPARTURE_DELAY"] else None
                event = dict(
                    event_id=f"flight-{idx}",
                    timestamp=stamp.strftime("%Y-%m-%dT%H:%M:%S"),
                    airline=r["AIRLINE"],
                    cancelled=int(r["CANCELLED"]),
                    departure_delay=delay,
                    origin=r["ORIGIN_AIRPORT"],
                    destination=r["DESTINATION_AIRPORT"],
                )
            except (ValueError, TypeError, KeyError):
                continue
            seen.add(key)
            events.append(event)
            if len(events) == n:
                break
    if len(events) != n:
        raise SystemExit(f"Hanya {len(events)} baris unik valid; diperlukan {n}.")

    # Satu objek JSON per baris.
    events.sort(key=lambda e: (e["timestamp"], e["event_id"]))
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    with dest.open("w", encoding="utf-8", newline="\n") as f:
        for e in events:
            f.write(json.dumps(e, separators=(",", ":")) + "\n")
    print(
        f"{len(events)} event sumber unik ditulis ke {dest}; "
        f'{events[0]["timestamp"]} .. {events[-1]["timestamp"]}'
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Menyiapkan event penerbangan untuk Kafka")
    p.add_argument("--input", default="data/flights.csv")
    p.add_argument("--output", default="data/events.jsonl")
    p.add_argument("--n", type=int, default=100000)
    a = p.parse_args()
    if a.n < 1:
        p.error("--n harus positif")
    make_events(a.input, a.output, a.n)

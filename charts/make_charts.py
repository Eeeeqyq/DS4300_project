"""Make the two business-question charts from the Athena results.

Run after the pipeline has finished (it reads output/athena/*.csv):
    python charts/make_charts.py

Saves the charts to output/charts/.
"""

import csv
from pathlib import Path

import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "output" / "athena"
OUT = ROOT / "output" / "charts"


def read(name):
    with open(RESULTS / f"{name}.csv") as f:
        return list(csv.DictReader(f))


def bq1_chart():
    """Average trips per dry weekday for each temperature band."""
    rows = read("01_bq1_ridership_by_weather")
    rows = [r for r in rows if r["rain_level"] == "1 dry" and r["day_type"] == "weekday"]
    bands = [r["temp_band"][2:] for r in rows]  # drop the "1 " sort prefix
    trips = [float(r["avg_trips_per_day"]) for r in rows]

    fig, ax = plt.subplots(figsize=(7, 4))
    bars = ax.bar(bands, trips, color="#1F3A5F")
    ax.bar_label(bars, labels=[f"{t:,.0f}" for t in trips])
    ax.set_title("Average trips per dry weekday, by daily high")
    ax.set_ylabel("Trips per day")
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(OUT / "bq1_trips_by_temperature.png", dpi=200)
    plt.close(fig)


def bq2_chart(top=3):
    """Stations that empty out (red) or fill up (green) the most per dock on dry days."""
    losing = read("03_bq2_stations_losing_bikes")[:top]
    filling = read("04_bq2_stations_filling_up")[:top]
    rows = filling + list(reversed(losing))  # biggest fill-up at the bottom, biggest loss at the top
    names = [r["station_name"].split(" - ")[0] for r in rows]  # "Watermark Seaport - Boston Wharf Rd..." -> "Watermark Seaport"
    values = [float(r["dry_day_net_outflow_per_dock"]) for r in rows]
    colors = ["#2E7D6B" if v < 0 else "#B54A3C" for v in values]

    fig, ax = plt.subplots(figsize=(7, 4))
    bars = ax.barh(names, values, color=colors)
    ax.bar_label(bars, labels=[f"{v:.2f}" for v in values], padding=3)
    ax.axvline(0, color="#9AA3AF", linewidth=1)
    ax.set_title("Net bikes lost per dock on a dry day\n(green fills up, red empties out)")
    ax.set_xlabel("(departures - arrivals) / docks")
    ax.spines[["top", "right"]].set_visible(False)
    ax.set_xlim(min(values) - 0.45, max(values) + 0.3)
    fig.tight_layout()
    fig.savefig(OUT / "bq2_station_rebalancing.png", dpi=200)
    plt.close(fig)


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    bq1_chart()
    bq2_chart()
    print(f"Saved charts to {OUT}")

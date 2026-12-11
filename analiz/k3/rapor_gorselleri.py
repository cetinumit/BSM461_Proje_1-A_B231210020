"""Z0 şemasını ve Spark toplu çıktısından Z10 5xx ısı haritasını üretir."""

import argparse
import csv
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch
import numpy as np


ROOT = Path(__file__).resolve().parents[2]
OUTPUT = Path(__file__).resolve().parent / "grafikler"
# Çıktı sütunları, 2026 Kasım–Aralık dönemi için Türkiye yerel saatindedir.
TURKIYE = timezone(timedelta(hours=3))


def hourly_rates(source):
    days = defaultdict(dict)
    with source.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            local = datetime.fromisoformat(row["gun_tr"]).replace(
                hour=int(row["saat_tr"]), tzinfo=TURKIYE
            )
            utc = local.astimezone(timezone.utc)
            requests, errors = int(row["istek"]), int(row["hata_5xx"])
            if utc.hour in days[utc.date()] or not 0 <= errors <= requests:
                raise ValueError(f"Tekrarlı saat veya geçersiz sayım: {utc.isoformat()}")
            days[utc.date()][utc.hour] = 100 * errors / requests if requests else np.nan
    if not days:
        raise ValueError("Saatlik veri boş.")
    first, last = min(days), max(days)
    dates = [first + timedelta(days=i) for i in range((last - first).days + 1)]
    hours = np.full((len(dates), 24), np.nan)
    for i, day in enumerate(dates):
        for h, rate in days[day].items():
            hours[i, h] = rate
    return dates, hours


def heatmap(source, output):
    dates, hours = hourly_rates(source)
    fig, ax = plt.subplots(figsize=(8.0, 5.2), layout="constrained")
    colors = plt.get_cmap("viridis").copy()
    colors.set_bad("#e8edf2")
    grid = ax.imshow(hours, cmap=colors, aspect="auto", vmin=0,
                     vmax=max(35, float(np.nanmax(hours))))
    fig.colorbar(grid, ax=ax, pad=0.025, label="5xx oranı (%)")
    ax.set(xticks=range(0, 24, 2), xlabel="Saat başlangıcı (UTC)",
           yticks=range(len(dates)), ylabel="Tarih (UTC)")
    labels = [d.strftime("%d.%m") + ("*" if np.isnan(row).any() else "")
              for d, row in zip(dates, hours)]
    ax.set_yticklabels(labels)
    for row, values in enumerate(hours):
        for hour in np.flatnonzero(values > 10):
            ax.text(hour, row, f"{values[hour]:.0f}", ha="center", va="center",
                    fontsize=8, color="#15162b", weight="bold")
    ax.set_title("Saatlik 5xx hata oranı", loc="left", weight="bold", fontsize=15)
    if np.isnan(hours).any():
        ax.text(0, -0.17, "* Kısmi gün: gri hücrelerde hesaplanabilir veri yok.",
                transform=ax.transAxes, fontsize=9)
    fig.savefig(output, dpi=240, facecolor="white")
    plt.close(fig)

    complete = hours[~np.isnan(hours).any(axis=1)]
    spikes = complete[complete > 10]
    if complete.size and spikes.size:
        print(f"Tam UTC gün: {len(complete)}; kısmi gün: {len(dates)-len(complete)}")
        print(f"Gün başına %10 üstü saat: {list((complete > 10).sum(axis=1))}")
        print(f"Patlama aralığı: {spikes.min():.6f}–{spikes.max():.6f}%")
        print(f"Diğer saatlerde maksimum: {complete[complete <= 10].max():.6f}%")
        print(f"Patlama saatleri (UTC): {list(np.argmax(complete, axis=1))}")


def architecture(output):
    fig, ax = plt.subplots(figsize=(8, 5.7), layout="constrained")
    ax.set(xlim=(0, 14), ylim=(0.1, 9))
    ax.axis("off")
    blue, teal, ink = "#e8f1fc", "#e5f4ed", "#183049"

    def box(x, y, width, label, fill="#f4f6f8", height=0.99):
        ax.add_patch(FancyBboxPatch((x-width/2, y-height/2), width, height,
                                    boxstyle="round,pad=0.05,rounding_size=0.11",
                                    fc=fill, ec="#668199", lw=1.05, zorder=3))
        ax.text(x, y, label, ha="center", va="center", fontsize=11, color=ink, zorder=4)

    def arrow(a, b, both=False):
        ax.annotate("", xy=b, xytext=a, arrowprops=dict(
            arrowstyle="<->" if both else "->", color="#526b80", lw=1.3))

    box(7, 8.18, 5.1, "Sentetik web logları\nPython 3.12 üretici", height=1.04)
    box(4, 6.63, 4.25, "S3 · SeaweedFS 4.48\nHam JSONL + IP boyutu", teal)
    box(10, 6.63, 4.25, "Kafka 4.0.0 · 6 bölüm\nIP anahtarlı olay günlüğü", blue)
    box(4, 5.10, 4.25, "Spark Batch 3.5.3\nTemizleme · JOIN · özet", teal)
    box(10, 5.10, 4.9, "Spark Structured Streaming 3.5.3\nPencere · watermark", blue)
    box(2.2, 3.24, 3.6, "Delta Lake 3.2.1 · Parquet\nTemiz veri ve karantina")
    box(6.0, 3.24, 3.35, "Spark sonuç CSV’leri\nPython toplu yükleyici", teal)
    box(11.6, 3.24, 4.1, "S3 · Akış Parquet\nKarantina ve checkpoint", blue)
    box(7, 1.25, 4.3, "Elasticsearch 8.15.3\nServis deposu ve arama", blue)
    box(11.6, 1.25, 3.4, "Kibana 8.15.3\nGösterge paneli", blue)
    for a, b in [((6.2, 7.67), (4.6, 7.13)), ((7.8, 7.67), (9.4, 7.13)),
                 ((4, 6.12), (4, 5.62)), ((10, 6.12), (10, 5.62)),
                 ((3.35, 4.58), (2.48, 3.75)), ((4.65, 4.58), (5.62, 3.75)),
                 ((6.25, 2.73), (6.73, 1.77)), ((9.0, 4.58), (8.02, 1.77)),
                 ((9.16, 1.25), (9.87, 1.25))]:
        arrow(a, b)
    arrow((11.1, 4.58), (11.48, 3.76), both=True)
    ax.text(9.08, 2.38, "Akış özetleri\n--es", ha="center", va="center",
            fontsize=8.6, color=ink)
    ax.plot([1.86, 0.23, 0.23, 4.08], [6.63, 6.63, 1.25, 1.25],
            color="#526b80", lw=1.2, ls="--")
    arrow((4.08, 1.25), (4.83, 1.25))
    ax.text(0.6, 1.58, "Geçmiş olay yükleyici\nMaskeli log belgeleri",
            fontsize=8.6, color=ink)
    fig.savefig(output, dpi=240, facecolor="white")
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "analiz/sonuc_gun_saat.csv")
    args = parser.parse_args()
    heatmap(args.input, OUTPUT / "saatlik_5xx_isi_haritasi.png")
    architecture(OUTPUT / "mimari_sade.png")


if __name__ == "__main__":
    main()

# -*- coding: utf-8 -*-
"""Şekil: watermark (geç veri) deneyi — üç G11 koşusunda sayılan / kaçan (olcumler.csv'den, elle sayı yok).

  docker compose exec araclar pip install matplotlib      # kapsayıcıda yoksa bir kez
  docker compose exec araclar python analiz/sekil_watermark.py
Çıktı: rapor/sekiller/watermark.png
"""
import csv, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

KOK = "/kit"
olc = {r[1]: float(r[4]) for r in csv.reader(open(f"{KOK}/kanit/olcumler.csv", encoding="utf-8"))
       if r and r[1].startswith("z8_w-")}
KOSULAR = [("w-kart", "Kart koşulu\n%1 geç, ≤ 2 dk"),
           ("w-gec30", "%30 geç, ≤ 2 dk"),
           ("w-gec30-10dk", "%30 geç, ≤ 10 dk")]
gonderilen = [olc[f"z8_{k}_uretici_gonderilen"] for k, _ in KOSULAR]
beklenen = [olc[f"z8_{k}_sabit_pencere_beklenen"] for k, _ in KOSULAR]
sayilan = [olc[f"z8_{k}_sabit_pencere_sayilan"] for k, _ in KOSULAR]
kacan = [olc[f"z8_{k}_sabit_pencere_kacan"] for k, _ in KOSULAR]
oran = [olc[f"z8_{k}_sabit_pencere_kacan_oran"] for k, _ in KOSULAR]
assert all(b == s + k for b, s, k in zip(beklenen, sayilan, kacan))

MAVI, TURUNCU = "#257de0", "#f47230"          # kategorik 1-2 (doğrulandı: validate_palette.js, light)
METIN, IKINCIL, IZGARA = "#1f1f1f", "#6b6b6b", "#e6e6e6"
tr = lambda v: f"{int(v):,}".replace(",", ".")

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 11})
fig, ax = plt.subplots(figsize=(8.2, 4.6), dpi=200)
x = range(len(KOSULAR))
G = 0.5
ax.bar(x, sayilan, G, color=MAVI, label="Sayılan (akış işinin yazdığı)", zorder=2, edgecolor="white", linewidth=2)
ax.bar(x, kacan, G, bottom=sayilan, color=TURUNCU, label="Kaçan (watermark'ın attığı)", zorder=2,
       edgecolor="white", linewidth=2)          # iki dolgu arasında 2 px yüzey boşluğu
for i in x:
    ax.text(i, sayilan[i] / 2, tr(sayilan[i]), ha="center", va="center", color="white", fontsize=11, fontweight="bold")
    if kacan[i] > 0:
        ax.text(i, sayilan[i] + kacan[i] / 2, f"{tr(kacan[i])}\n(%{oran[i]:.2f})".replace(f"{oran[i]:.2f}", f"{oran[i]:.2f}".replace(".", ",")),
                ha="center", va="center", color=METIN, fontsize=10, fontweight="bold")
    else:
        ax.text(i, beklenen[i] + 300, "kaçan 0", ha="center", va="bottom", color=METIN, fontsize=10)
ax.set_xticks(list(x), [e for _, e in KOSULAR], color=METIN)
ax.set_ylabel("Olay (yazılan sabit pencerelerde)", color=IKINCIL)
ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: tr(v)))
ax.grid(axis="y", color=IZGARA, zorder=0); ax.set_axisbelow(True)
for k in ("top", "right", "left"): ax.spines[k].set_visible(False)
ax.spines["bottom"].set_color(IKINCIL); ax.tick_params(axis="y", colors=IKINCIL, length=0)
ax.set_ylim(0, max(beklenen) * 1.12)
ax.set_title("Watermark 2 dk: kaybı belirleyen geç veri oranı değil, gecikme", loc="left", color=METIN, fontsize=13)
fig.text(0.01, 0.01, f"Her koşuda üretici {tr(gonderilen[0])} olay gönderdi; çubuk = Kafka'dan hesaplanan beklenen (yazılan pencereler). "
         "Kaynak: kanit/olcumler.csv (z8_w-*).", fontsize=8, color=IKINCIL)
ax.legend(loc="upper left", frameon=False, fontsize=10)
fig.tight_layout(rect=(0, 0.04, 1, 1))
os.makedirs(f"{KOK}/rapor/sekiller", exist_ok=True)
fig.savefig(f"{KOK}/rapor/sekiller/watermark.png")
print("✓ rapor/sekiller/watermark.png", list(zip(sayilan, kacan)))

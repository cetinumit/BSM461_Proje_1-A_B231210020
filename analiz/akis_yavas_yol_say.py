# -*- coding: utf-8 -*-
"""Akış 2'nin cevabı: akış işinin S3'e yazdığı pencerelerde en yavaş yol hangisi çıktı? (bütün deney koşuları)

  docker compose exec araclar python analiz/akis_yavas_yol_say.py [--kaydet]
Kaynak: s3://islenmis/akis/log/<deney>/yavas_yol/batch_id=N/ (is/akis_log.py, pencere başına en yavaş yol, tek satır).
Geçmiş verideki sağlama K1'in analiz/yavas_yol.py'sinde (z8_yavas_yol_*); burada yalnız akış çıktısı sayılır.
"""
import argparse, csv
from datetime import datetime, timezone
import duckdb

ap = argparse.ArgumentParser()
ap.add_argument("--kaydet", action="store_true")
a = ap.parse_args()
c = duckdb.connect()
c.execute("""LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';
             SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1'""")
V = "read_parquet('s3://islenmis/akis/log/*/yavas_yol/*/*.parquet', filename=true, hive_partitioning=true)"
satir = c.execute(f"""SELECT split_part(filename, '/', 6) AS deney, pencere_baslangic, yol_kalibi, olay_sayisi, ort_sure_ms
                      FROM {V} ORDER BY 1, 2""").fetchall()
for r in satir:
    print(f"{r[0]:<14}{r[1]:%H:%M}  {r[2]:<14}{r[3]:>5} olay  {r[4]:>6} ms")
assert len({(r[0], r[1]) for r in satir}) == len(satir), "aynı pencere iki kez yazılmış"
deneyler = sorted({r[0] for r in satir})
KENAR = 30   # kazanan yolda 30'dan az olay → üretici başlarken/biterken ya da geç verinin atıldığı kenar pencere
dolu = [r for r in satir if r[3] >= KENAR]
kenar = [r for r in satir if r[3] < KENAR]
sepet = [r for r in dolu if r[2] == "/sepet"]
print(f"\n{len(deneyler)} koşu, {len(satir)} pencere; dolu {len(dolu)} (en yavaşı /sepet: {len(sepet)}), kenar {len(kenar)} "
      f"({', '.join(f'{r[0]} {r[1]:%H:%M} {r[2]} {r[3]} olay' for r in kenar)})")
print(f"dolu pencerelerde /sepet ortalaması {min(r[4] for r in sepet)}–{max(r[4] for r in sepet)} ms, "
      f"kazanan yolun olayı en az {min(r[3] for r in dolu)}; kenar pencerelerde en çok {max(r[3] for r in kenar)}")
if a.kaydet:
    t = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    y = f"akis_yavas_yol_say.py: {len(deneyler)} akış koşusunun yavas_yol çıktısı (S3, pencere başına en yavaş yol)"
    OLC = [["z8_akis_yavas_yol_pencere", y + ": yazılan pencere", len(satir), "pencere"],
           ["z8_akis_yavas_yol_dolu_pencere", y + f": kazanan yolda >= {KENAR} olay olan pencere", len(dolu), "pencere"],
           ["z8_akis_yavas_yol_sepet_pencere", y + ": dolu pencerelerden en yavaşı /sepet olan", len(sepet), "pencere"],
           ["z8_akis_yavas_yol_kenar_pencere", y + f": kazanan yolda < {KENAR} olay olan (kenar) pencere", len(kenar), "pencere"],
           ["z8_akis_yavas_yol_sepet_ort_min", y + ": dolu pencerelerde /sepet ortalama süresi, en küçük", min(r[4] for r in sepet), "ms"],
           ["z8_akis_yavas_yol_sepet_ort_max", y + ": dolu pencerelerde /sepet ortalama süresi, en büyük", max(r[4] for r in sepet), "ms"],
           ["z8_akis_yavas_yol_dolu_olay_min", y + ": dolu pencerelerde kazanan yolun olayı, en az", min(r[3] for r in dolu), "olay"],
           ["z8_akis_yavas_yol_kenar_olay_max", y + ": kenar pencerelerde kazanan yolun olayı, en çok", max(r[3] for r in kenar), "olay"]]
    with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows([[t, ad, yon, 1, deger, birim] for ad, yon, deger, birim in OLC])
    print(f"✓ {len(OLC)} ölçüm kanit/olcumler.csv'ye eklendi")

# -*- coding: utf-8 -*-
"""En yavaş yol hangisi? Akış 2 sorusunun 14 günlük toplu veriyle sağlaması (DuckDB, temiz Parquet).

Çalıştırma (önce is/toplu_is.py çalışmış olmalı):
  docker compose exec araclar python analiz/yavas_yol.py --kaydet
"""
import argparse, csv
from datetime import datetime, timezone
import duckdb

ap = argparse.ArgumentParser()
ap.add_argument("--kaydet", action="store_true", help="ölçümleri kanit/olcumler.csv'ye ekle")
a = ap.parse_args()

c = duckdb.connect()
c.execute("""LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';
             SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1'""")
VERI = "'s3://islenmis/log/*/*.parquet'"

# 1. Yol kalıbı başına ortalama yanıt süresi
yollar = c.execute(f"""SELECT yol_kalibi, count(*), round(avg(sure_ms), 1) AS ort, round(quantile_cont(sure_ms, 0.95), 1)
                       FROM {VERI} GROUP BY 1 ORDER BY ort DESC""").fetchall()
print(f"{'yol':<18}{'istek':>10}{'ort ms':>9}{'p95 ms':>9}")
for y, n, ort, p95 in yollar:
    print(f"{y:<18}{n:>10}{ort:>9}{p95:>9}")

# 2. Akış 2 sorusuyla aynı: her 5 dakikalık pencerenin en yavaş yolu
kazanan = c.execute(f"""WITH w AS (SELECT time_bucket(INTERVAL 5 MINUTE, zaman) AS t, yol_kalibi, avg(sure_ms) AS ort
                                   FROM {VERI} GROUP BY 1, 2)
                        SELECT yol, count(*) FROM (SELECT t, arg_max(yol_kalibi, ort) AS yol FROM w GROUP BY t)
                        GROUP BY 1 ORDER BY 2 DESC""").fetchall()
pencere = sum(n for _, n in kazanan)
print("\n5 dk pencerede en yavaş yol:", ", ".join(f"{y}: {n}" for y, n in kazanan))

if a.kaydet:
    t = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    k = "yavas_yol.py: 2.988.051 temiz satır / 14 gün; "
    ortanca = sorted(o for _, _, o, _ in yollar)[len(yollar) // 2]
    satirlar = [["yavas_yol_1_ort_sure", f"{yollar[0][0]} ortalama yanıt süresi (en yavaş yol)", yollar[0][2], "ms"],
                ["yavas_yol_2_ort_sure", f"{yollar[1][0]} ortalama yanıt süresi (ikinci)", yollar[1][2], "ms"],
                ["yavas_yol_ortanca", "13 yol kalıbının ortalamalarının ortancası", ortanca, "ms"],
                ["yavas_yol_1_pencere", f"{kazanan[0][0]} en yavaş olduğu 5 dk pencere (toplam {pencere})", kazanan[0][1], "pencere"],
                ["yavas_yol_1_pencere_payi", f"{kazanan[0][0]} en yavaş olduğu pencere / {pencere}", round(100 * kazanan[0][1] / pencere, 1), "%"]]
    with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f, lineterminator="\n").writerows([[t, "z8_" + ad, k + y, 1, s, b] for ad, y, s, b in satirlar])
    print(f"✓ {len(satirlar)} ölçüm kanit/olcumler.csv'ye eklendi")
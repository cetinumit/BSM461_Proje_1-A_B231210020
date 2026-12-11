# -*- coding: utf-8 -*-
"""Akış 1 için 5xx oranı eşiğini toplu veriden hesaplar (Z8, G10).

Toplu veride (s3a://ham/log/) akış işiyle AYNI hesap yapılır: kirli kayıtlar atılır, 8 alanın tamamına göre tekilleştirilir,
5 dk kayan pencere / 1 dk kayma ile pencere başına 5xx oranı = durum>=500 sayısı / olay sayısı.
Bu oranların dağılımı (p50…p99, en çok) yazdırılır; eşik = p99 (pencerelerin %1'i "olağandışı").

  docker compose exec spark spark-submit is/esik_hesapla.py [--kaydet]
"""
import argparse, csv
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--kaydet", action="store_true")
ap.add_argument("--esik", type=float, default=0.20, help="denenecek eşik (varsayılan 0,20 ≈ 2 × p95)")
a = ap.parse_args()

spark = (SparkSession.builder.appName("esik-hesapla")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

SEMA = "olay_zamani STRING, ip STRING, yontem STRING, yol STRING, durum INT, bayt LONG, sure_ms DOUBLE, ajan STRING"
ALANLAR = ["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]
df = (spark.read.schema(SEMA).json("s3a://ham/log/")
      .dropna(subset=ALANLAR).dropDuplicates(ALANLAR)
      .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
pen = (df.groupBy(F.window("olay_zamani", "5 minutes", "1 minute"))
         .agg(F.count("*").alias("n"), F.sum((F.col("durum") >= 500).cast("int")).alias("h"))
         .withColumn("oran", F.col("h") / F.col("n")))
# verinin kenarlarındaki yarım pencereleri at (ilk/son 4 dk) — içleri eksik dolu
sinir = df.agg(F.min("olay_zamani").alias("a"), F.max("olay_zamani").alias("b")).first()
pen = pen.filter((F.col("window.start") >= F.lit(sinir["a"])) & (F.col("window.end") <= F.lit(sinir["b"]))).cache()
n_pen = pen.count()
yuzdelik = pen.approxQuantile("oran", [0.5, 0.9, 0.95, 0.99], 0.0)
ozet = pen.agg(F.min("oran"), F.max("oran"), F.avg("n"), F.min("n")).first()
p50, p90, p95, p99 = yuzdelik
print(f"pencere sayısı: {n_pen} (5 dk / 1 dk kayma) · pencere başı olay: ort {ozet[2]:.1f}, en az {ozet[3]}")
print(f"5xx oranı: en az {ozet[0]:.4f} · p50 {p50:.4f} · p90 {p90:.4f} · p95 {p95:.4f} · p99 {p99:.4f} · en çok {ozet[1]:.4f}")
SINIRLAR = [0, 0.10, 0.12, 0.15, 0.20, 0.30, 0.50, 0.70, 1.01]
print("histogram (pencere sayısı):")
for alt, ust in zip(SINIRLAR, SINIRLAR[1:]):
    print(f"   [{alt:.2f}, {ust:.2f}) : {pen.filter((F.col('oran') >= alt) & (F.col('oran') < ust)).count()}")
bosluk = pen.filter((F.col("oran") >= 0.15)).agg(F.min("oran")).first()[0]
normal_max = pen.filter(F.col("oran") < 0.15).agg(F.max("oran")).first()[0]
print(f"0,15 altındaki en yüksek oran: {normal_max:.4f} · 0,15 ve üstündeki en düşük oran: {bosluk:.4f}")
# seçilen eşiği aşan pencereler: hepsi günlük büyük patlamanın çevresinde mi? (yanlış alarm denetimi)
es = pen.filter(F.col("oran") >= a.esik)
es_ozet = (es.groupBy(F.to_date("window.start").alias("gun"))
             .agg(F.count("*").alias("pencere"), F.min("window.start").alias("ilk"), F.max("window.end").alias("son"))
             .orderBy("gun").collect())
print(f"eşik {a.esik}: aşan pencere {es.count()} · güne göre:")
for r in es_ozet:
    print(f"   {r['gun']}: {r['pencere']} pencere, {r['ilk']} … {r['son']}")
disari = es.filter(~F.hour("window.start").isin(4, 5)).orderBy("window.start")   # bu iki günde (12-09, 12-10) büyük patlama 05:00–05:20 UTC; 14 günde saat değişiyor (rapor 7.2)
n_disari = disari.count()
print(f"büyük patlama (04–05 UTC) dışında eşiği aşan pencere (yanlış alarm adayı): {n_disari}")
disari.select(F.col("window.start").alias("baslangic"), "n", "h", F.round("oran", 4).alias("oran")).show(truncate=False)
asan = pen.filter(F.col("oran") > p99).orderBy("window.start")
print(f"p99'u aşan pencere: {asan.count()}")
asan.select(F.col("window.start").alias("baslangic"), "n", "h", F.round("oran", 4).alias("oran")).show(40, truncate=False)

if a.kaydet:
    t = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    y = "esik_hesapla.py: s3a://ham/log/ temiz+tekil, window(5 min, 1 min), oran=5xx/olay"
    satirlar = [[t, "z8_esik_pencere_sayisi", y, 1, n_pen, "pencere"]] + \
               [[t, f"z8_esik_5xx_{ad}", y + f" · approxQuantile {ad} (kesin, hata 0)", 1, round(v, 4), "oran"]
                for ad, v in [("p50", p50), ("p90", p90), ("p95", p95), ("p99", p99)]] + \
               [[t, "z8_esik_5xx_max", y, 1, round(ozet[1], 4), "oran"],
                [t, "z8_esik_p99_asan_pencere", y, 1, asan.count(), "pencere"],
                [t, "z8_esik_secilen", "esik_hesapla.py --esik: 2 × p95 (0,1045) ≈ 0,209 → 0,20", 1, a.esik, "oran"],
                [t, "z8_esik_asan_pencere", y + f" · oran >= {a.esik}", 1, es.count(), "pencere"],
                [t, "z8_esik_yanlis_alarm_adayi", y + f" · oran >= {a.esik} ve saat 04–05 UTC dışı", 1, n_disari, "pencere"]]
    with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows(satirlar)
    print(f"✓ {len(satirlar)} ölçüm kanit/olcumler.csv'ye eklendi")
spark.stop()

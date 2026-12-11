# -*- coding: utf-8 -*-
"""DOSYA DÜZENİ (Z4): küçük dosya problemi (önce/sonra) ve tarih=… klasörlerinin kazancı

Çalıştırma (önce is/toplu_is.py çalışmış olmalı):
  docker compose exec spark spark-submit --driver-memory 2g is/dosya_duzeni.py --kaydet
"""
import argparse, contextlib, csv, io, random, time
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=5, help="her ölçüm kaç kez")
ap.add_argument("--kaydet", action="store_true", help="ölçümleri kanit/olcumler.csv'ye ekle")
a = ap.parse_args()

spark = (SparkSession.builder.appName("dosya-duzeni")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

TEMIZ = "s3a://islenmis/log/"                # toplu_is.py'nin yazdığı temiz veri
YOL = {"once": "s3a://islenmis/duzen/once", "sonra": "s3a://islenmis/duzen/sonra"}
OLCUMLER = []


def olc(ne, yontem, sonuc, birim, tekrar=1):
    zaman = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    OLCUMLER.append([zaman, ne, f"dosya_duzeni.py: {yontem} (2.988.051 temiz satır / 14 gün)", tekrar, sonuc, birim])
    print(f"   · {ne}: {sonuc} {birim}")


def olc_sure(ne, yontem, l):
    tek = " / ".join(f"{x:.3f}" for x in l)
    olc(ne, f"{yontem}; tek tek: {tek}", round(sum(l) / len(l), 3), "sn", len(l))


def dosyalar(yol):
    """Klasördeki veri dosyalarının boyutları (_SUCCESS sayılmaz)."""
    p = spark._jvm.org.apache.hadoop.fs.Path(yol)
    it = p.getFileSystem(spark._jsc.hadoopConfiguration()).listFiles(p, True)
    boyutlar = []
    while it.hasNext():
        d = it.next()
        if not d.getPath().getName().startswith("_"):
            boyutlar.append(d.getLen())
    return boyutlar


def sorgu(df):
    df.filter(F.col("durum") >= 500).groupBy("yol_kalibi").count().collect()


# ── 1. Aynı veriyi iki düzende yaz (kodek ikisinde de zstd: tek fark dosya sayısı olsun)
temiz = spark.read.parquet(TEMIZ)
DUZEN = {"once": temiz.repartition(8),       # tarihler 8 parçaya karışık → her parça her güne ayrı dosya yazar
         "sonra": temiz.repartition("tarih")}  # bir günün bütün satırları aynı parçada → günde tek dosya
for ad, df in DUZEN.items():
    print(f"\n[{ad}]")
    df.write.mode("overwrite").option("compression", "zstd").partitionBy("tarih").parquet(YOL[ad])
    b = dosyalar(YOL[ad])
    olc(f"z4_{ad}_dosya_sayisi", f"{ad}: veri dosyası", len(b), "dosya")
    olc(f"z4_{ad}_ort_dosya", f"{ad}: toplam / dosya sayısı", round(sum(b) / len(b) / 1e6, 3), "MB")
    olc(f"z4_{ad}_toplam", f"{ad}: toplam boyut", round(sum(b) / 1e6, 1), "MB")

# ── 2. Önce ↔ sonra: klasörü listeleme ve sorgu süresi
random.seed(1)
liste, sorgu_s = {k: [] for k in YOL}, {k: [] for k in YOL}
for tur in range(a.tekrar + 1):              # 0. tur ısınma, sayılmaz
    for k in random.sample(list(YOL), 2):    # sıra her turda karışık
        t0 = time.perf_counter()
        dosyalar(YOL[k])
        t1 = time.perf_counter()
        sorgu(spark.read.parquet(YOL[k]))
        t2 = time.perf_counter()
        if tur > 0:
            liste[k].append(t1 - t0)
            sorgu_s[k].append(t2 - t1)
print("\n[listeleme ve sorgu]")
for k in YOL:
    olc_sure(f"z4_{k}_listeleme_sure", f"{k}: bütün dosyaları listeleme", liste[k])
for k in YOL:
    olc_sure(f"z4_{k}_sorgu_sure", f"{k}: okuma + yol kalıbına göre 5xx sayımı", sorgu_s[k])

# ── 3. tarih=… klasörü ne kazandırıyor? Tek gün sorgusu: klasör atlama ↔ bütün dosyaları okuma
df = spark.read.parquet(YOL["sonra"])
gun = df.agg(F.max("tarih")).first()[0]
TEK_GUN = {"klasorle": df.filter(F.col("tarih") == F.lit(gun)),          # yalnızca o günün klasörü okunur
           "klasorsuz": df.filter(F.substring("olay_zamani", 1, 10) == str(gun))}   # 14 günün hepsi okunur
assert TEK_GUN["klasorle"].count() == TEK_GUN["klasorsuz"].count()       # ikisi aynı satırları bulmalı
gun_s = {k: [] for k in TEK_GUN}
for tur in range(a.tekrar + 1):
    for k in random.sample(list(TEK_GUN), 2):
        t0 = time.perf_counter()
        sorgu(TEK_GUN[k])
        if tur > 0:
            gun_s[k].append(time.perf_counter() - t0)
print(f"\n[tek gün: {gun}]")
for k in TEK_GUN:
    olc_sure(f"z4_tek_gun_{k}_sure", f"tek gün 5xx sayımı, {k}", gun_s[k])

with open("/kit/kanit/explain-3.txt", "w", encoding="utf-8") as f:
    for k in TEK_GUN:
        b = io.StringIO()
        with contextlib.redirect_stdout(b):
            TEK_GUN[k].filter(F.col("durum") >= 500).groupBy("yol_kalibi").count().explain(mode="formatted")
        f.write(f"##### Tek gün sorgusu, {k}\n{b.getvalue()}\n")

# ── 4. Ölçümleri kaydet
if a.kaydet:
    with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f, lineterminator="\n").writerows(OLCUMLER)
    print(f"✓ {len(OLCUMLER)} ölçüm kanit/olcumler.csv'ye eklendi")
spark.stop()
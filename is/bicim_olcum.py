# -*- coding: utf-8 -*-
"""DOSYA BİÇİMİ (Z2): JSON ↔ Parquet boyutu ve sorgu süresi; snappy / zstd / gzip karşılaştırması

Çalıştırma (önce toplu veri üretin):
  docker compose exec spark spark-submit --driver-memory 2g is/bicim_olcum.py --kaydet
"""
import argparse, csv, random, time
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=5, help="her ölçüm kaç kez")
ap.add_argument("--kaydet", action="store_true", help="ölçümleri kanit/olcumler.csv'ye ekle")
a = ap.parse_args()

spark = (SparkSession.builder.appName("bicim-olcum")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

HAM = "s3a://ham/log/"
CIKTI = "s3a://islenmis/bicim/"              # deneme kopyaları: bicim/snappy, bicim/zstd, bicim/gzip
KODEKLER = ["snappy", "zstd", "gzip"]
OLCUMLER = []


def olc(ne, yontem, sonuc, birim, tekrar=1):
    zaman = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    OLCUMLER.append([zaman, ne, f"bicim_olcum.py: {yontem} (3M satır / 14 gün)", tekrar, sonuc, birim])
    print(f"   · {ne}: {sonuc} {birim}")


def boyut(yol):
    """S3'teki klasörün toplam baytı ve veri dosyası sayısı (_SUCCESS sayılmaz)."""
    p = spark._jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    it, bayt, adet = fs.listFiles(p, True), 0, 0
    while it.hasNext():
        d = it.next()
        if not d.getPath().getName().startswith("_"):
            bayt, adet = bayt + d.getLen(), adet + 1
    return bayt, adet
# ── 1. Aynı 3 milyon satırı üç kodekle Parquet olarak yaz
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()), T.StructField("ip", T.StringType()),
    T.StructField("yontem", T.StringType()), T.StructField("yol", T.StringType()),
    T.StructField("durum", T.IntegerType()), T.StructField("bayt", T.LongType()),
    T.StructField("sure_ms", T.DoubleType()), T.StructField("ajan", T.StringType())])
ALANLAR = [f.name for f in SEMA.fields]
ham = spark.read.schema(SEMA).json(HAM).select(*ALANLAR)

print("\n[yazma]")
for k in KODEKLER:
    t0 = time.perf_counter()
    ham.write.mode("overwrite").option("compression", k).parquet(CIKTI + k)
    print(f"   {k} yazıldı ({time.perf_counter() - t0:.1f} sn)")

# ── 2. Boyutlar
print("\n[boyut]")
json_bayt, json_adet = boyut(HAM)
olc("z2_json_boyut", f"s3a://ham/log/ toplamı, {json_adet} dosya", round(json_bayt / 1e6, 1), "MB")
for k in KODEKLER:
    b, adet = boyut(CIKTI + k)
    olc(f"z2_parquet_{k}_boyut", f"Parquet {k}, {adet} dosya", round(b / 1e6, 1), "MB")
    olc(f"z2_json_parquet_{k}_oran", f"JSON boyutu / Parquet {k} boyutu", round(json_bayt / b, 2), "kat")

    # ── 3. Süreler
veri = {"json": ham, **{k: spark.read.parquet(CIKTI + k) for k in KODEKLER}}
random.seed(1)


def sorgu(df):      # yola göre 5xx sayısı: 8 sütundan 2'si lazım
    df.filter(F.col("durum") >= 500).groupBy("yol").count().orderBy(F.desc("count")).collect()


def tam_oku(df):    # bütün satır ve sütunları oku, hiçbir yere yazma
    df.write.format("noop").mode("overwrite").save()


for ad, isi, aciklama in [("sorgu", sorgu, "yola göre 5xx sayımı"), ("tam_okuma", tam_oku, "8 sütunun tamamını okuma")]:
    sure = {k: [] for k in veri}
    for tur in range(a.tekrar + 1):          # 0. tur ısınma, sayılmaz
        for k, df in random.sample(list(veri.items()), len(veri)):   # sıra her turda karışık
            t0 = time.perf_counter()
            isi(df)
            if tur > 0:
                sure[k].append(time.perf_counter() - t0)
    print(f"\n[{ad}: {aciklama}]")
    for k, l in sure.items():
        tek = " / ".join(f"{x:.3f}" for x in l)
        olc(f"z2_{ad}_{k}_sure", f"{aciklama}, {k}; tek tek: {tek}", round(sum(l) / len(l), 3), "sn", len(l))
        # ── 4. Ölçümleri kaydet
if a.kaydet:
    with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f, lineterminator="\n").writerows(OLCUMLER)
    print(f"✓ {len(OLCUMLER)} ölçüm kanit/olcumler.csv'ye eklendi")
spark.stop()
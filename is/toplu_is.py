# -*- coding: utf-8 -*-
"""TOPLU HAT (Z5 + Z10 kirli veri): ham JSON → temizle/karantina → Parquet → JOIN → iki soru → Delta + CSV
Çalıştırma: docker compose exec spark spark-submit --driver-memory 2g is/toplu_is.py --kaydet --bekle 300
"""
import argparse, contextlib, csv, io, time
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="log", choices=["log"])
ap.add_argument("--kaydet", action="store_true", help="ölçümleri kanit/olcumler.csv'ye ekle")
ap.add_argument("--bekle", type=int, default=0, help="Spark UI bitişte kaç saniye açık kalsın")
a = ap.parse_args()

spark = (SparkSession.builder.appName("toplu-log")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

HAM = "s3a://ham/log/"
BOYUT = "s3a://ham/boyut/log/ip_bilgisi.csv"
PARQUET = "s3a://islenmis/log/"
KARANTINA = "s3a://islenmis/log_kirli/"
TABLOLAR = "s3a://tablolar/"
OLCUMLER = []


def olc(ne, yontem, sonuc, birim, tekrar=1):
    """Bir ölçümü ekrana yazar; --kaydet verilirse iş sonunda olcumler.csv'ye eklenir."""
    zaman = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    OLCUMLER.append([zaman, ne, f"toplu_is.py: {yontem} (3M satır / 14 gün)", tekrar, sonuc, birim])
    print(f"   · {ne}: {sonuc} {birim}")

    # ── 1. Ham veriyi oku (şema elle: çıkarım veriyi bir kez fazladan okurdu)
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()), T.StructField("ip", T.StringType()),
    T.StructField("yontem", T.StringType()), T.StructField("yol", T.StringType()),
    T.StructField("durum", T.IntegerType()), T.StructField("bayt", T.LongType()),
    T.StructField("sure_ms", T.DoubleType()), T.StructField("ajan", T.StringType())])
ALANLAR = [f.name for f in SEMA.fields]
ham = spark.read.schema(SEMA).json(HAM)      # tarih sütunu klasör adından (tarih=…/) gelir

# ── 2. Kirli veri: atmak yerine karantina; tekrarlar 8 alanın hepsine göre ayıklanır
t0 = time.time()
kusurlu = F.lit(False)
for k in ALANLAR:
    kusurlu = kusurlu | F.col(k).isNull()
sebep = F.concat_ws(",", *[F.when(F.col(k).isNull(), F.lit(k)) for k in ALANLAR])
ham.filter(kusurlu).withColumn("kusurlu_alan", sebep).coalesce(1).write.mode("overwrite").parquet(KARANTINA)

temiz = (ham.filter(~kusurlu).dropDuplicates(ALANLAR)
            .withColumn("zaman", F.to_timestamp("olay_zamani"))
            .withColumn("yol_kalibi", F.regexp_replace("yol", r"/\d+$", "/{n}")))   # /urun/17 → /urun/{n}
temiz.repartition("tarih").write.mode("overwrite").option("compression", "zstd").partitionBy("tarih").parquet(PARQUET)
sure_hat = time.time() - t0

# ── 3. Sayımlar. Elle şemada "alan yok" ile "alan null" ayırt edilemez → ikisi ham metinden sayılır
p = spark.read.parquet(PARQUET)
n_ham, n_kirli, n_temiz = ham.count(), spark.read.parquet(KARANTINA).count(), p.count()
metin = spark.read.text(HAM)
eksik = F.lit(False)
for k in ALANLAR:
    eksik = eksik | ~F.col("value").contains(f'"{k}":')
n_eksik = metin.filter(eksik).count()
n_bos = metin.filter(F.col("value").contains('": null')).count()

print("\n[kirli veri]")
olc("z10_ham_satir", "ham JSON count()", n_ham, "satır")
olc("z10_kirli_satir", "en az bir alanı eksik/null → karantina", n_kirli, "satır")
olc("z10_kirli_orani", "kirli / ham", round(100 * n_kirli / n_ham, 3), "%")
olc("z10_kirli_eksik_alan", "ham metinde alan adı hiç yok", n_eksik, "satır")
olc("z10_kirli_null_deger", "ham metinde değer null", n_bos, "satır")
olc("z10_tekrar_satir", "ham − kirli − temiz", n_ham - n_kirli - n_temiz, "satır")
olc("z10_temiz_satir", "temiz Parquet count()", n_temiz, "satır")
olc("z5_temizle_yaz_suresi", "oku → karantina → dedup → Parquet", round(sure_hat, 1), "sn")


# ── 4. İki toplu soru + JOIN
ip_bilgisi = spark.read.csv(BOYUT, header=True, schema="ip STRING, ulke STRING, kurum_turu STRING")
hata = (F.col("durum") >= 500).cast("int")                       # 5xx ise 1, değilse 0
OZET = [F.count("*").alias("istek"), F.sum(hata).alias("hata_5xx"),
        F.round(100 * F.avg(hata), 3).alias("oran_5xx_yuzde")]
TR = F.from_utc_timestamp("zaman", "Europe/Istanbul")            # UTC → Türkiye saati

# Soru 1: saate göre trafik
soru1 = p.groupBy(F.hour(TR).alias("saat_tr")).agg(*OZET).orderBy("saat_tr")
gun_saat = (p.groupBy(F.to_date(TR).alias("gun_tr"), F.hour(TR).alias("saat_tr"))
             .agg(*OZET).orderBy("gun_tr", "saat_tr"))
# Soru 2: en çok 5xx üreten yollar
soru2 = p.groupBy("yol_kalibi").agg(*OZET).orderBy(F.desc("hata_5xx"))


def kurum_sorgusu():      # JOIN: kurum türüne göre 5xx oranı
    return (p.join(ip_bilgisi, "ip").groupBy("kurum_turu")
             .agg(*OZET).orderBy(F.desc("oran_5xx_yuzde")))


def hata_sorgusu():       # yalnızca 5xx satırları: filtrenin Parquet'e itildiğini explain'de gösterir
    return (p.filter(F.col("durum") >= 500).join(ip_bilgisi, "ip")
             .groupBy("yol_kalibi", "kurum_turu").count().orderBy(F.desc("count")))

# ── 5. Sonuçları göster, CSV (grafikler için) ve Delta olarak yaz
def csv_yaz(df, ad):
    with open(f"/kit/analiz/{ad}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(df.columns)
        w.writerows(df.collect())


print("\n[sonuçlar]")
for ad, df in [("saatlik", soru1), ("5xx_yol", soru2), ("5xx_kurum", kurum_sorgusu()), ("gun_saat", gun_saat)]:
    df.show(24, truncate=False)
    csv_yaz(df, f"sonuc_{ad}")
    df.coalesce(1).write.format("delta").mode("overwrite").save(f"{TABLOLAR}log_{ad}")

    # ── 6. Performans kararı: broadcast ↔ sort-merge JOIN
def plan(df):
    b = io.StringIO()
    with contextlib.redirect_stdout(b):
        df.explain(mode="formatted")
    return b.getvalue()


ESIK = {"broadcast": "10485760", "sort_merge": "-1"}             # 10 MB = Spark varsayılanı, -1 = broadcast kapalı
sure = {"broadcast": [], "sort_merge": []}
for i, (ad, esik) in enumerate(ESIK.items(), 1):
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", esik)
    with open(f"/kit/kanit/explain-{i}.txt", "w", encoding="utf-8") as f:
        f.write(f"# JOIN: {ad} (autoBroadcastJoinThreshold={esik})\n\n")
        f.write("##### A) kurum türüne göre 5xx oranı (süresi ölçülen sorgu)\n" + plan(kurum_sorgusu()))
        f.write("\n##### B) 5xx istekleri, yol + kurum türü (filtre itme)\n" + plan(hata_sorgusu()))
    kurum_sorgusu().collect()                                    # ısınma turu, sayılmaz

for _ in range(5):                                               # sırayla biri, öteki: ikisi de eşit koşulda
    for ad, esik in ESIK.items():
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", esik)
        spark.sparkContext.setJobDescription(f"JOIN ölçümü: {ad}")
        t0 = time.perf_counter()
        kurum_sorgusu().collect()
        sure[ad].append(time.perf_counter() - t0)

print("\n[JOIN ölçümü]")
for ad, l in sure.items():
    tek = " / ".join(f"{x:.3f}" for x in l)
    olc(f"z5_join_{ad}_sure", f"{ad} JOIN ortalaması; tek tek: {tek}", round(sum(l) / len(l), 3), "sn", len(l))

    # ── 7. Ölçümleri kaydet, Spark UI için bekle, kapan
if a.kaydet:
    with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f, lineterminator="\n").writerows(OLCUMLER)
    print(f"✓ {len(OLCUMLER)} ölçüm kanit/olcumler.csv'ye eklendi")
if a.bekle:
    print(f"Spark UI açık: http://localhost:4040 ({a.bekle} sn)", flush=True)
    time.sleep(a.bekle)
spark.stop()
# -*- coding: utf-8 -*-
"""Bir akış deneyinin çıktısını ölçer (Z8 — G10, G11, G12).

Karşılaştırma: Kafka konusunun TAMAMI toplu (batch) okunur → aynı temizlik + tekilleştirme → 5 dk sabit pencere
başına "beklenen" olay sayısı. Akış işinin yol_ortalama çıktısındaki (5 dk sabit pencere) toplam "sayılan".
Yalnızca akış işinin YAZDIĞI pencereler karşılaştırılır (üretici durunca watermark ilerlemez, son pencereler yazılmaz).
  kaçan = beklenen − sayılan   (watermark'tan geç gelip atılan olaylar; eksiye düşerse çift sayım)
Ayrıca: hata_orani pencerelerinin yazılma gecikmesi (yazilma_zamani − pencere_bitis / pencere_baslangic),
uyarı sayısı, kirli kayıt sayısı (akış çıktısı ↔ Kafka), örnek satırlar.

  docker compose exec spark spark-submit is/akis_ozet.py --deney g10 --gonderilen 36000 [--kaydet] [--ornek kanit/akis-ornek-cikti.txt]
"""
import argparse, csv, json, os
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--deney", required=True)
ap.add_argument("--konu", default="web-loglari")
ap.add_argument("--gonderilen", type=int, default=None, help="üreticinin yazdığı '✓ toplam N olay'")
ap.add_argument("--kaydet", action="store_true")
ap.add_argument("--yalniz", default=None, help="--kaydet ile yalnızca bu ölçüm adlarını yaz (virgüllü), ör. önceki koşuda kaydedilenleri tekrarlamamak için")
ap.add_argument("--ornek", default=None, help="örnek çıktı satırlarının yazılacağı dosya (/kit altına göre)")
a = ap.parse_args()

spark = (SparkSession.builder.appName(f"akis-ozet-{a.deney}")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
TABAN = f"s3a://islenmis/akis/log/{a.deney}"
SEMA = "olay_zamani STRING, ip STRING, yontem STRING, yol STRING, durum INT, bayt LONG, sure_ms DOUBLE, ajan STRING"
ALANLAR = ["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]
OLC, CIKTI = [], []


def yaz(s=""):
    print(s)
    CIKTI.append(s)


def olc(ne, yontem, sonuc, birim):
    OLC.append([datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"), f"z8_{a.deney}_{ne}", yontem, 1, sonuc, birim])
    yaz(f"   · {ne}: {sonuc} {birim}")


# ── Kafka'nın tamamı (gerçek) ────────────────────────────────────────────
k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", a.konu)
     .option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
     .select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"), F.col("timestamp").alias("kafka_zamani"))
     .select("o.*", "kafka_zamani").withColumn("olay_zamani", F.to_timestamp("olay_zamani"))).cache()
eksiksiz = F.lit(True)
for c in ALANLAR:
    eksiksiz = eksiksiz & F.col(c).isNotNull()
n_kafka = k.count()
n_kirli = k.filter(~eksiksiz).count()
temiz = k.filter(eksiksiz)
n_temiz = temiz.count()
tekil = temiz.dropDuplicates(ALANLAR)
n_tekil = tekil.count()
n_gec = temiz.filter((F.col("kafka_zamani").cast("double") - F.col("olay_zamani").cast("double")) >= 30).count()
n_cok_gec = temiz.filter((F.col("kafka_zamani").cast("double") - F.col("olay_zamani").cast("double")) > 120).count()
yaz(f"=== Deney {a.deney} · Kafka '{a.konu}' (toplu okuma) ===")
if a.gonderilen is not None:
    olc("uretici_gonderilen", "uretici.py çıktısı '✓ toplam N olay' (tekrarlar hariç)", a.gonderilen, "olay")
olc("kafka_mesaj", "spark.read kafka earliest→latest count()", n_kafka, "mesaj")
olc("kafka_kirli", "eksik alan / null içeren mesaj", n_kirli, "mesaj")
olc("kafka_temiz_tekil", "temiz mesajların dropDuplicates(8 alan) sonrası", n_tekil, "olay")
olc("kafka_tekrar", "temiz − tekil (birebir aynı mesaj fazlası)", n_temiz - n_tekil, "mesaj")
olc("kafka_gec_30sn", "temiz mesajda kafka_zamani − olay_zamani ≥ 30 sn", n_gec, "mesaj")
olc("kafka_gec_120sn_ustu", "temiz mesajda kafka_zamani − olay_zamani > 120 sn (watermark'tan geç)", n_cok_gec, "mesaj")

# ── Akış çıktısı ─────────────────────────────────────────────────────────
yol = spark.read.parquet(f"{TABAN}/yol_ortalama")
sayilan = yol.groupBy("pencere_baslangic").agg(F.sum("olay_sayisi").alias("sayilan"))
beklenen = (tekil.groupBy(F.window("olay_zamani", "5 minutes").start.alias("pencere_baslangic"))
                 .agg(F.count("*").alias("beklenen")))
kars = sayilan.join(beklenen, "pencere_baslangic", "left").withColumn("kacan", F.col("beklenen") - F.col("sayilan")) \
              .orderBy("pencere_baslangic").cache()
top = kars.agg(F.sum("beklenen"), F.sum("sayilan"), F.count("*")).first()
yaz("\n[Akış 2 tabanı — 5 dk sabit pencereler: beklenen (Kafka) ↔ sayılan (akış)]")
for r in kars.collect():
    yaz(f"   {r['pencere_baslangic']}  beklenen {r['beklenen']}  sayılan {r['sayilan']}  kaçan {r['kacan']}")
olc("yazilan_sabit_pencere", "yol_ortalama'daki farklı pencere", top[2], "pencere")
olc("sabit_pencere_beklenen", "yazılan pencerelerde Kafka'daki temiz+tekil olay", top[0], "olay")
olc("sabit_pencere_sayilan", "yazılan pencerelerde akış çıktısındaki olay_sayisi toplamı", top[1], "olay")
olc("sabit_pencere_kacan", "beklenen − sayılan", top[0] - top[1], "olay")
olc("sabit_pencere_kacan_oran", "(beklenen − sayılan) / beklenen", round(100 * (top[0] - top[1]) / top[0], 3) if top[0] else 0, "%")

h = spark.read.parquet(f"{TABAN}/hata_orani").cache()
g = (h.withColumn("bitis_sonrasi_sn", F.col("yazilma_zamani").cast("double") - F.col("pencere_bitis").cast("double"))
      .withColumn("baslangic_sonrasi_sn", F.col("yazilma_zamani").cast("double") - F.col("pencere_baslangic").cast("double")))
gs = g.agg(F.count("*"), F.min("bitis_sonrasi_sn"), F.expr("percentile(bitis_sonrasi_sn, 0.5)"), F.max("bitis_sonrasi_sn"),
           F.max("baslangic_sonrasi_sn"), F.sum(F.col("uyari").cast("int")), F.max("oran_5xx"), F.min("oran_5xx")).first()
yaz("\n[Akış 1 — 5xx oranı, kayan pencere]")
olc("hata_orani_pencere", "hata_orani çıktısındaki satır", gs[0], "pencere")
olc("gecikme_bitis_min", "min(yazilma_zamani − pencere_bitis)", round(gs[1], 1), "sn")
olc("gecikme_bitis_medyan", "medyan(yazilma_zamani − pencere_bitis)", round(gs[2], 1), "sn")
olc("gecikme_bitis_max", "max(yazilma_zamani − pencere_bitis)", round(gs[3], 1), "sn")
olc("gecikme_baslangic_max", "max(yazilma_zamani − pencere_baslangic) — en kötü durum olay→cevap", round(gs[4], 1), "sn")
olc("uyari_pencere", "uyari=true pencere", gs[5], "pencere")
olc("oran_5xx_max", "max(oran_5xx)", gs[6], "oran")

# Kayan pencerelerde de karşılaştır (1 dk kayma → kesinti dakikasını içeren pencereler ayrı ayrı görünür)
bek_kayan = (tekil.groupBy(F.window("olay_zamani", "5 minutes", "1 minute").start.alias("pencere_baslangic"))
                  .agg(F.count("*").alias("beklenen"),
                       F.round(F.avg((F.col("durum") >= 500).cast("double")), 4).alias("beklenen_oran")))
kk = (h.select("pencere_baslangic", F.col("olay_sayisi").alias("sayilan"), "oran_5xx", "uyari", "esik")
       .join(bek_kayan, "pencere_baslangic", "left").withColumn("fark", F.col("beklenen") - F.col("sayilan"))
       .orderBy("pencere_baslangic"))
yaz("\n[Akış 1 — kayan pencereler: beklenen (Kafka) ↔ sayılan (akış)]")
for r in kk.collect():
    yaz(f"   {r['pencere_baslangic']}  beklenen {r['beklenen']}  sayılan {r['sayilan']}  fark {r['fark']}"
        f"  ·  oran beklenen {r['beklenen_oran']}  akış {r['oran_5xx']}  uyarı {r['uyari']}")
kt = kk.agg(F.sum("beklenen"), F.sum("sayilan"), F.max(F.abs("fark"))).first()
olc("kayan_pencere_beklenen_toplam", "hata_orani pencerelerinde Kafka'daki temiz+tekil olay toplamı (pencereler örtüşür)", kt[0], "olay")
olc("kayan_pencere_sayilan_toplam", "hata_orani olay_sayisi toplamı", kt[1], "olay")
olc("kayan_pencere_max_fark", "max |beklenen − sayılan| (pencere başına)", kt[2], "olay")
ku = kk.agg(F.sum((F.col("uyari") & (F.col("beklenen_oran") <= F.col("esik"))).cast("int")),
            F.sum((~F.col("uyari") & (F.col("beklenen_oran") > F.col("esik"))).cast("int")),
            F.max(F.abs(F.col("beklenen_oran") - F.col("oran_5xx")))).first()
olc("yanlis_uyari", "akış uyarı verdi ama Kafka'nın tamamına göre oran ≤ eşik (pencere)", ku[0], "pencere")
olc("kacan_uyari", "Kafka'nın tamamına göre oran > eşik ama akış uyarı vermedi (pencere)", ku[1], "pencere")
olc("oran_max_fark", "max |beklenen_oran − akış oran_5xx| (pencere başına)", ku[2], "oran")

kirli_akis = spark.read.parquet(f"{TABAN}/kirli").count()
olc("akis_kirli", "kirli çıktısındaki satır (Kafka'daki kirli ile aynı olmalı)", kirli_akis, "satır")

# ── Örnek satırlar ───────────────────────────────────────────────────────
yaz("\n[Örnek — hata_orani (ilk 8 pencere)]")
for r in h.orderBy("pencere_baslangic").limit(8).collect():
    yaz("   " + json.dumps({k: str(v) for k, v in r.asDict().items()}, ensure_ascii=False))
yaz("\n[Örnek — yavas_yol (pencere başına en yavaş yol kalıbı)]")
for r in spark.read.parquet(f"{TABAN}/yavas_yol").orderBy("pencere_baslangic").collect():
    yaz("   " + json.dumps({k: str(v) for k, v in r.asDict().items()}, ensure_ascii=False))
yaz("\n[Örnek — kirli (ilk 3)]")
for r in spark.read.parquet(f"{TABAN}/kirli").orderBy("kafka_zamani").limit(3).collect():
    yaz("   " + r["ham_deger"])

# ── İlerleme günlüğünden watermark / tekilleştirme sayaçları ─────────────
gunluk = f"/kit/kanit/akis-ilerleme-{a.deney}.jsonl"
if os.path.exists(gunluk):
    dusen = {"agg": 0, "dedup": 0, "dedup_tekrar": 0}
    for s in open(gunluk, encoding="utf-8"):
        p = json.loads(s)
        if p["sorgu"] != "yavas_yol":
            continue
        for d in p["durum"]:
            if d["operatorName"] == "dedupeWithinWatermark":
                dusen["dedup"] += d["numRowsDroppedByWatermark"] or 0
                dusen["dedup_tekrar"] += d["numDroppedDuplicateRows"] or 0
            else:
                dusen["agg"] += d["numRowsDroppedByWatermark"] or 0
    yaz("\n[Spark ilerleme sayaçları — yavas_yol sorgusu]")
    olc("spark_watermark_dusen_dedup", f"{os.path.basename(gunluk)}: dedupeWithinWatermark numRowsDroppedByWatermark toplamı", dusen["dedup"], "satır")
    olc("spark_watermark_dusen_agg", f"{os.path.basename(gunluk)}: toplama operatörü numRowsDroppedByWatermark toplamı", dusen["agg"], "satır")
    olc("spark_tekrar_dusen", f"{os.path.basename(gunluk)}: numDroppedDuplicateRows toplamı", dusen["dedup_tekrar"], "satır")

if a.kaydet:
    with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows([r for r in OLC if not a.yalniz or r[1].split(f"z8_{a.deney}_")[1] in a.yalniz.split(",")])
    print(f"✓ {len(OLC) if not a.yalniz else len(a.yalniz.split(','))} ölçüm kanit/olcumler.csv'ye eklendi")
if a.ornek:
    with open(os.path.join("/kit", a.ornek), "w", encoding="utf-8") as f:
        f.write(f"# Akış deneyi {a.deney} — komut: docker compose exec spark spark-submit is/akis_ozet.py --deney {a.deney}"
                f"{' --gonderilen ' + str(a.gonderilen) if a.gonderilen is not None else ''}\n")
        f.write("\n".join(CIKTI) + "\n")
spark.stop()

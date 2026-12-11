# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Şablon 1 (web logları): Kafka 'web-loglari' → Spark Structured Streaming → S3 (Parquet).

İki akış sorusu (yönerge Z8, PROJE.md):
  Akış 1 · Son 5 dakikada 5xx oranı eşiği aştı mı?        → sorgu "hata_orani"  (kayan pencere 5 dk / 1 dk kayma)
  Akış 2 · Pencerede ortalama yanıt süresi en yüksek yol?  → sorgu "yavas_yol"   (sabit pencere 5 dk)
Ayrıca kirli kayıtlar (eksik alan / null) atılmaz, ayrı yere yazılır → sorgu "kirli" (sayılıp raporlanır, K13).

Çalıştırma (iki terminal; her DENEY temiz konu + temiz checkpoint ile — K13):
  docker compose exec araclar python araclar/uretici.py --grup B231210020 --sablon log --hiz 50
  docker compose exec spark spark-submit is/akis_log.py --cikti s3 --deney d1          # S3'e
  docker compose exec spark spark-submit is/akis_log.py                                # geliştirme: konsol
Çıktı: s3a://islenmis/akis/log/<deney>/{hata_orani,yavas_yol,yol_ortalama,kirli}/
Checkpoint: s3a://islenmis/_checkpoint/log/<deney>/<sorgu>/   İlerleme günlüğü: kanit/akis-ilerleme-<deney>.jsonl
Özet/gecikme ölçümü: docker compose exec spark spark-submit is/akis_ozet.py --deney d1

KARARLAR (rapor 8. bölüm; sayılar kanit/olcumler.csv'de):
  · Watermark 2 dk: senaryo kartı "olayların %1'i en fazla 2 dk geç" + "kayıp en fazla %1". 2 dk'dan geç gelen olay
    yok sayılır (kart bunun olmayacağını söylüyor). Bedeli gecikme: bir pencerenin sonucu pencere bitişinden ~2 dk
    (+ tetik aralığı) sonra yazılır. Kayan pencerede bir 5xx patlamasını içeren ilk pencere en geç 1 dk sonra kapanır →
    uyarı ≈ 1 + 2 + 0,5 dk; en kötü durumda (olay pencerenin başında) 5 + 2 + 0,5 = 7,5 dk = 450 sn < kartın 600 sn'si.
    Daha kısa watermark → daha hızlı ama geç olaylar kaybolur (G11'de --gec-orani 0.3 ile ölçülür).
  · Eşik 0,20: toplu veride (is/esik_hesapla.py) 5 dk pencerelerde 5xx oranı p50 0,0574 · p95 0,1045 · p99 0,7596.
    p99 kullanılamaz: eşik verisindeki iki günde (12-09, 12-10) büyük patlama pencerelerin %1'inden fazlasını
    kaplıyor, p99 patlamanın içine düşüyor. (14 günlük veride patlama her gün bir saat, ama saati değişiyor — rapor 7.2.)
    0,20 ≈ 2 × p95: aşan 51 pencerenin 48'i büyük patlama, 3'ü gece düşük hacimli (52–59 olay) tek bir dönem.
  · Tekilleştirme: olay kimliği yok → 8 alanın tamamı (K13). dropDuplicatesWithinWatermark: aynı olay watermark
    içinde ikinci kez gelirse atılır; durum yalnızca watermark kadar tutulur.
  · Akış 2'de yol "kalıba" indirgenir (/urun/123 → /urun/{n}): ham yolda tek olaylı /urun/x pencerenin "en yavaşı"
    olurdu; soru hangi sayfa TÜRÜNÜN yavaşladığı.
  · startingOffsets=earliest: her deney temiz konuyla başlar, işin açılmasından önce üretilen olaylar da sayılsın.
    Yeniden başlatmada bu ayar kullanılmaz; Spark checkpoint'teki ofsetten devam eder.
  · Çıktı: hata_orani ve kirli → Parquet dosya hedefi (Spark'ın _spark_metadata commit günlüğü: bir yığın ya tamamen
    görünür ya hiç; yeniden işlenen yığın ikinci kez eklenmez). yavas_yol → foreachBatch (sıralama gerekiyor),
    her yığın batch_id=N klasörüne "overwrite" ile yazılır → yeniden işlenirse aynı klasörün üstüne yazar (idempotent).
"""
import argparse, json, os, time
from pyspark.sql import SparkSession, Window, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3"])
ap.add_argument("--deney", default="gelistirme", help="çıktı/checkpoint alt klasörü — her deney için yeni ad")
ap.add_argument("--esik", type=float, default=0.20, help="5xx oranı eşiği (is/esik_hesapla.py)")
ap.add_argument("--watermark", default="2 minutes")
ap.add_argument("--tetik", default="30 seconds")
ap.add_argument("--sure", type=int, default=0, help="kaç saniye sonra düzgünce dursun (0 = Ctrl+C)")
ap.add_argument("--konu", default="web-loglari")
ap.add_argument("--es", action="store_true", help="sonuçları Elasticsearch'e de yaz (akis-5xx, akis-yavas-yol)")
a = ap.parse_args()
ES = "http://elasticsearch:9200"


def es_yaz(indeks, satirlar, kimlik_alanlari):
    """_bulk index; _id = pencere (+ yol) → aynı yığın yeniden işlenirse aynı belgenin üstüne yazar (idempotent)."""
    import urllib.request
    if not satirlar:
        return
    govde = []
    for r in satirlar:
        d = {k: (v.isoformat() + "Z" if hasattr(v, "isoformat") else v) for k, v in r.items()}
        d["deney"] = a.deney
        kimlik = a.deney + "|" + "|".join(str(d[k]) for k in kimlik_alanlari)
        govde += [json.dumps({"index": {"_index": indeks, "_id": kimlik}}), json.dumps(d, ensure_ascii=False)]
    istek = urllib.request.Request(f"{ES}/_bulk", data=("\n".join(govde) + "\n").encode("utf-8"),
                                   headers={"Content-Type": "application/x-ndjson"}, method="POST")
    with urllib.request.urlopen(istek, timeout=30) as y:
        cevap = json.loads(y.read())
    if cevap.get("errors"):
        raise RuntimeError(f"ES bulk hatası ({indeks}): {str(cevap)[:500]}")

spark = (SparkSession.builder.appName(f"akis-log-{a.deney}")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

SEMA = "olay_zamani STRING, ip STRING, yontem STRING, yol STRING, durum INT, bayt LONG, sure_ms DOUBLE, ajan STRING"
ALANLAR = ["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]
TABAN = f"s3a://islenmis/akis/log/{a.deney}"
CP = f"s3a://islenmis/_checkpoint/log/{a.deney}"

# ── 1. Kafka'dan oku ───────────────────────────────────────────────────────
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", a.konu)
       .option("startingOffsets", "earliest")
       .load())
olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                      F.col("value").cast("string").alias("ham_deger"),
                      F.col("timestamp").alias("kafka_zamani"), "partition", "offset")
              .select("o.*", "ham_deger", "kafka_zamani", "partition", "offset")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))

eksiksiz = F.lit(True)
for c in ALANLAR:
    eksiksiz = eksiksiz & F.col(c).isNotNull()

# ── 2. Temiz + tekil akış ──────────────────────────────────────────────────
tekil = (olaylar.filter(eksiksiz)
                .withWatermark("olay_zamani", a.watermark)
                .dropDuplicatesWithinWatermark(ALANLAR))

# Akış 1: 5 dk kayan pencere, 1 dk kayma
hata_orani = (tekil.groupBy(F.window("olay_zamani", "5 minutes", "1 minute").alias("pencere"))
                   .agg(F.count("*").alias("olay_sayisi"),
                        F.sum((F.col("durum") >= 500).cast("int")).alias("hata_5xx"),
                        F.max("kafka_zamani").alias("son_kafka_zamani"))
                   .select(F.col("pencere.start").alias("pencere_baslangic"),
                           F.col("pencere.end").alias("pencere_bitis"),
                           "olay_sayisi", "hata_5xx",
                           F.round(F.col("hata_5xx") / F.col("olay_sayisi"), 4).alias("oran_5xx"),
                           (F.col("hata_5xx") / F.col("olay_sayisi") >= a.esik).alias("uyari"),
                           F.lit(a.esik).alias("esik"),
                           "son_kafka_zamani",
                           F.current_timestamp().alias("yazilma_zamani")))

# Akış 2: 5 dk sabit pencere, yol kalıbı başına ortalama süre
yol_ort = (tekil.withColumn("yol_kalibi", F.regexp_replace("yol", r"/[0-9]+$", "/{n}"))
                .groupBy(F.window("olay_zamani", "5 minutes").alias("pencere"), "yol_kalibi")
                .agg(F.count("*").alias("olay_sayisi"), F.round(F.avg("sure_ms"), 1).alias("ort_sure_ms"),
                     F.round(F.expr("percentile_approx(sure_ms, 0.95)"), 1).alias("p95_sure_ms")))


def yavas_yol_yaz(df, batch_id):
    """Append modunda bir pencerenin bütün yolları aynı yığında gelir → yığın içinde sıralamak yeterli."""
    if df.isEmpty():
        return
    df = (df.select(F.col("pencere.start").alias("pencere_baslangic"), F.col("pencere.end").alias("pencere_bitis"),
                    "yol_kalibi", "olay_sayisi", "ort_sure_ms", "p95_sure_ms")
            .withColumn("yazilma_zamani", F.current_timestamp()).withColumn("batch_id", F.lit(batch_id)))
    sira = Window.partitionBy("pencere_baslangic").orderBy(F.desc("ort_sure_ms"), "yol_kalibi")
    en = df.withColumn("sira", F.row_number().over(sira)).filter("sira = 1").drop("sira")
    if a.cikti == "konsol":
        print(f"--- yavas_yol · batch {batch_id}")
        en.orderBy("pencere_baslangic").show(truncate=False)
    else:   # idempotent: aynı batch_id yeniden işlenirse aynı klasörün üstüne yazılır
        df.write.mode("overwrite").parquet(f"{TABAN}/yol_ortalama/batch_id={batch_id}")
        en.write.mode("overwrite").parquet(f"{TABAN}/yavas_yol/batch_id={batch_id}")
    if a.es:
        es_yaz("akis-yavas-yol", [r.asDict() for r in en.drop("batch_id").collect()], ["pencere_baslangic"])


def hata_orani_es_yaz(df, batch_id):
    es_yaz("akis-5xx", [r.asDict() for r in df.drop("son_kafka_zamani").collect()], ["pencere_baslangic"])


kirli = olaylar.filter(~eksiksiz).select("ham_deger", "kafka_zamani", "partition", "offset")

# ── 3. Çıktı ───────────────────────────────────────────────────────────────
sorgular = []
if a.cikti == "konsol":
    sorgular.append(hata_orani.writeStream.queryName("hata_orani").outputMode("append").format("console")
                    .option("truncate", False).trigger(processingTime=a.tetik).start())
    sorgular.append(kirli.writeStream.queryName("kirli").outputMode("append").format("console")
                    .option("truncate", False).trigger(processingTime=a.tetik).start())
else:
    sorgular.append(hata_orani.writeStream.queryName("hata_orani").outputMode("append").format("parquet")
                    .option("path", f"{TABAN}/hata_orani").option("checkpointLocation", f"{CP}/hata_orani")
                    .trigger(processingTime=a.tetik).start())
    sorgular.append(kirli.writeStream.queryName("kirli").outputMode("append").format("parquet")
                    .option("path", f"{TABAN}/kirli").option("checkpointLocation", f"{CP}/kirli")
                    .trigger(processingTime=a.tetik).start())
if a.es:   # ayrı sorgu: Parquet hedefi ile ES aynı yazıcıyı paylaşamaz; kendi checkpoint'i var
    sorgular.append(hata_orani.writeStream.queryName("hata_orani_es").outputMode("append")
                    .foreachBatch(hata_orani_es_yaz).option("checkpointLocation", f"{CP}/hata_orani_es")
                    .trigger(processingTime=a.tetik).start())
sorgular.append(yol_ort.writeStream.queryName("yavas_yol").outputMode("append").foreachBatch(yavas_yol_yaz)
                .option("checkpointLocation", f"{CP}/yavas_yol").trigger(processingTime=a.tetik).start())

# ── 4. İlerleme günlüğü (G11: watermark'ın attığı ve tekilleştirmenin düşürdüğü satırlar) ──
gunluk = f"/kit/kanit/akis-ilerleme-{a.deney}.jsonl"
gorulen = set()
baslangic = time.time()
print(f"→ {len(sorgular)} sorgu çalışıyor · deney={a.deney} · çıktı={a.cikti} · ilerleme: {gunluk}")


def gunluge_yaz():
    with open(gunluk, "a", encoding="utf-8") as f:
        for q in sorgular:
            for p in q.recentProgress:
                anahtar = (q.name, p["batchId"])
                if anahtar in gorulen:
                    continue
                gorulen.add(anahtar)
                ozet = {"sorgu": q.name, "batchId": p["batchId"], "timestamp": p["timestamp"],
                        "numInputRows": p["numInputRows"], "batchDuration_ms": p.get("durationMs", {}).get("triggerExecution"),
                        "watermark": p.get("eventTime", {}).get("watermark"),
                        "durum": [{k: s.get(k) for k in ("operatorName", "numRowsTotal", "numRowsUpdated",
                                                         "numRowsDroppedByWatermark")}
                                  | {"numDroppedDuplicateRows": s.get("customMetrics", {}).get("numDroppedDuplicateRows")}
                                  for s in p.get("stateOperators", [])],
                        "kaynak_bitis": [s.get("endOffset") for s in p.get("sources", [])]}
                f.write(json.dumps(ozet, ensure_ascii=False) + "\n")


try:
    while all(q.isActive for q in sorgular):
        time.sleep(10)
        gunluge_yaz()
        if a.sure and time.time() - baslangic >= a.sure:
            print(f"→ {a.sure} sn doldu, sorgular durduruluyor")
            break
except KeyboardInterrupt:
    pass
for q in sorgular:
    if q.exception():
        print(f"✗ {q.name}: {q.exception()}")
gunluge_yaz()
for q in sorgular:
    q.stop()
spark.stop()

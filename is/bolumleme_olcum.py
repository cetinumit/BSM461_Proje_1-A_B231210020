# -*- coding: utf-8 -*-
"""Z3 — bölüm anahtarı adaylarını ve sıcak noktayı ölçer (yönerge Adım 7).

Her aday anahtar için:
  · en büyük anahtarın toplamdaki payı (%)
  · 8 bölüme hash'le dağıtınca en dolu bölüm ÷ ortalama  (Spark'ın repartition(8, anahtar) ile aynı:
    pmod(murmur3_hash(anahtar), 8))
Sıcak nokta için çözüm: ip + tuz (0..TUZ-1; tuz satırın kendi hash'inden — her çalıştırmada aynı) → önce/sonra.
Tekrar: dedup'sız ve dedup'lı (8 alanın tamamı, K13) satır ve 5xx sayısı.

Çalıştırma (depo kökünden):
  docker compose exec spark spark-submit is/bolumleme_olcum.py              # yalnızca yazdırır
  docker compose exec spark spark-submit is/bolumleme_olcum.py --kaydet     # kanit/olcumler.csv'ye de ekler
Veri: s3a://ham/log/ (G6: uretici.py --grup B231210020 --sablon log --toplu 200000 --gun 2)
"""
import argparse, csv, os
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--bolum", type=int, default=8)
ap.add_argument("--tuz", type=int, default=8, help="ip tuzlamasında tuz sayısı")
ap.add_argument("--kaydet", action="store_true")
a = ap.parse_args()

spark = (SparkSession.builder.appName("bolumleme-olcum")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()), T.StructField("ip", T.StringType()),
    T.StructField("yontem", T.StringType()), T.StructField("yol", T.StringType()),
    T.StructField("durum", T.IntegerType()), T.StructField("bayt", T.LongType()),
    T.StructField("sure_ms", T.DoubleType()), T.StructField("ajan", T.StringType())])
ALANLAR = [f.name for f in SEMA.fields]

ham = spark.read.schema(SEMA).json("s3a://ham/log/")
ham = (ham.withColumn("zaman", F.to_timestamp("olay_zamani"))
          .withColumn("saat", F.hour("zaman"))                 # UTC saat (0–23)
          .withColumn("tarih", F.to_date("zaman"))
          # tuz: satırın tüm alanlarından deterministik → aynı komut aynı sonucu verir
          .withColumn("tuz", F.pmod(F.hash(*[F.col(c) for c in ALANLAR]), F.lit(a.tuz)))
          .withColumn("ip_tuzlu", F.when(F.col("ip").isNotNull(), F.concat_ws("#", "ip", "tuz")))
          .cache())
N = ham.count()
OLCUMLER = []


def olc(ne, yontem, sonuc, birim):
    OLCUMLER.append([datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"), ne, yontem, 1, sonuc, birim])
    print(f"   · {ne}: {sonuc} {birim}")


def aday(ad, kolon):
    """Bir aday anahtar için iki sayı: en büyük anahtar payı ve en dolu bölüm / ortalama."""
    df = ham.filter(F.col(kolon).isNotNull())
    n = df.count()
    farkli = df.select(kolon).distinct().count()
    en_buyuk = df.groupBy(kolon).count().orderBy(F.desc("count")).first()
    bolumler = (df.withColumn("bolum", F.pmod(F.hash(F.col(kolon)), F.lit(a.bolum)))
                  .groupBy("bolum").count().collect())
    sayim = {r["bolum"]: r["count"] for r in bolumler}
    dolu = [sayim.get(b, 0) for b in range(a.bolum)]
    ort = n / a.bolum
    print(f"\n[{ad}] {farkli} farklı değer · {n:,} satır (null hariç) · {a.bolum} bölüm: {dolu}")
    print(f"   en büyük anahtar: {en_buyuk[kolon]} ({en_buyuk['count']:,} satır)")
    olc(f"z3_{ad}_en_buyuk_pay", f"bolumleme_olcum.py: max(count by {kolon}) / satır", round(100 * en_buyuk["count"] / n, 2), "%")
    olc(f"z3_{ad}_en_dolu_ort", f"bolumleme_olcum.py: pmod(hash({kolon}),{a.bolum}) en dolu / ortalama", round(max(dolu) / ort, 3), "oran")
    olc(f"z3_{ad}_bos_bolum", f"bolumleme_olcum.py: {a.bolum} bölümden boş kalan", sum(1 for d in dolu if d == 0), "bölüm")


print(f"toplam satır: {N:,}")
olc("z3_toplam_satir", "bolumleme_olcum.py: s3a://ham/log/ count()", N, "satır")
aday("ip", "ip")
aday("yol", "yol")
aday("saat", "saat")
aday("tarih", "tarih")
aday("ip_tuzlu", "ip_tuzlu")
print(f"   (ip_tuzlu = ip + '#' + tuz, tuz = pmod(hash(8 alan), {a.tuz}); okurken aynı ip'nin {a.tuz} parçası birleştirilir)")

# ── tekrar eden olaylar sonucu değiştiriyor mu? ───────────────────────────
print("\n[tekrar] dedup anahtarı: 8 alanın tamamı (K13)")
tekil = ham.dropDuplicates(ALANLAR)
N_tekil = tekil.count()
bes_ham = ham.filter(F.col("durum") >= 500).count()
bes_tekil = tekil.filter(F.col("durum") >= 500).count()
olc("z3_tekrar_fazlasi", "bolumleme_olcum.py: count() − dropDuplicates(8 alan).count()", N - N_tekil, "satır")
olc("z3_5xx_dedupsuz", "bolumleme_olcum.py: durum>=500 (ham)", bes_ham, "satır")
olc("z3_5xx_dedupli", "bolumleme_olcum.py: durum>=500 (dropDuplicates sonrası)", bes_tekil, "satır")
olc("z3_5xx_orani_dedupsuz", "bolumleme_olcum.py: 5xx / satır (ham)", round(100 * bes_ham / N, 4), "%")
olc("z3_5xx_orani_dedupli", "bolumleme_olcum.py: 5xx / satır (dedup)", round(100 * bes_tekil / N_tekil, 4), "%")
# en çok 5xx üreten yol: tekrarlar sıralamayı değiştiriyor mu?
for ad, df in [("dedupsuz", ham), ("dedupli", tekil)]:
    ilk = (df.filter(F.col("durum") >= 500).groupBy("yol").count().orderBy(F.desc("count"), "yol").limit(3).collect())
    print(f"   en çok 5xx üreten 3 yol ({ad}): {[(r['yol'], r['count']) for r in ilk]}")

if a.kaydet:
    yol = "/kit/kanit/olcumler.csv"
    yeni = not os.path.exists(yol)
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["tarih", "ne", "komut_yontem", "tekrar_sayisi", "sonuc", "birim"])
        w.writerows(OLCUMLER)
    print(f"\n✓ {len(OLCUMLER)} ölçüm {yol} dosyasına eklendi")
spark.stop()

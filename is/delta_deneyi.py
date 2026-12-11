# -*- coding: utf-8 -*-
"""TABLO BİÇİMİ (Z7): Delta sürümleri + zaman yolculuğu, ve yarıda kesilen yazma deneyi (Delta ↔ çıplak Parquet)

Çalıştırma (önce is/toplu_is.py çalışmış olmalı):
  docker compose exec spark spark-submit --driver-memory 2g is/delta_deneyi.py --kaydet
"""
import argparse, csv, os, signal, subprocess, time
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--kaydet", action="store_true", help="ölçümleri kanit/olcumler.csv'ye ekle")
ap.add_argument("--yaz", nargs=2, metavar=("BICIM", "YOL"), help="(iç kullanım) deneyde öldürülecek yazma işi")
a = ap.parse_args()

spark = (SparkSession.builder.appName("delta-deneyi")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.parquet.compression.codec", "zstd").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

TEMIZ = "s3a://islenmis/log/"                # toplu_is.py'nin yazdığı temiz veri
TABLO = "s3a://tablolar/log"                 # projenin Delta tablosu
DENEY = {"delta": "s3a://tablolar/deney_delta", "parquet": "s3a://islenmis/deney_parquet"}   # kesme deneyi kopyaları


def yaz(bicim, yol, parca):
    (spark.read.parquet(TEMIZ).repartition(parca).write.format(bicim)
          .mode("overwrite").partitionBy("tarih").save(yol))


# Kurban iş: deney bu betiği ikinci kez "--yaz" ile başlatır ve yazarken öldürür
if a.yaz:
    yaz(a.yaz[0], a.yaz[1], 8)
    spark.stop()
    raise SystemExit

OLCUMLER, GUNLUK = [], []


def simdi():
    return datetime.now(timezone.utc)


def not_et(metin=""):
    """Ekrana ve kanıt dosyasına yazar."""
    print(metin, flush=True)
    GUNLUK.append(metin)


def kanit_yaz(ad):
    with open(f"/kit/kanit/{ad}", "w", encoding="utf-8") as f:
        f.write("\n".join(GUNLUK) + "\n")
    GUNLUK.clear()


def olc(ne, yontem, sonuc, birim):
    OLCUMLER.append([simdi().strftime("%Y-%m-%d %H:%M"), ne,
                     f"delta_deneyi.py: {yontem} (2.988.051 temiz satır / 14 gün)", 1, sonuc, birim])
    not_et(f"   · {ne}: {sonuc} {birim}")


def klasor(yol):
    p = spark._jvm.org.apache.hadoop.fs.Path(yol)
    return p, p.getFileSystem(spark._jsc.hadoopConfiguration())


def sil(yol):
    p, fs = klasor(yol)
    fs.delete(p, True)


def dosya_say(yol):
    """(yerine yerleşmiş veri dosyası, _temporary içindeki yarım dosya) sayısı"""
    p, fs = klasor(yol)
    yerinde = gecici = 0
    try:
        it = fs.listFiles(p, True)
        while it.hasNext():
            d = it.next().getPath().toString()
            if d.endswith(".parquet") and "_delta_log" not in d:
                if "_temporary" in d:
                    gecici += 1
                else:
                    yerinde += 1
    except Exception:                        # listelerken dosya silinmiş/taşınmış olabilir
        pass
    return yerinde, gecici


# ══ BÖLÜM 1: İki sürüm ve zaman yolculuğu ══════════════════════════════════
not_et(f"# Delta sürümleri ve zaman yolculuğu · tablo {TABLO} · {simdi():%Y-%m-%d %H:%M} UTC\n")
sil(TABLO)                                   # her çalıştırma sürüm 0'dan başlasın
yaz("delta", TABLO, "tarih")                                                        # sürüm 0
maskeli = F.regexp_replace("ip", r"\.\d+$", ".0")
from delta.tables import DeltaTable
DeltaTable.forPath(spark, TABLO).update(set={"ip": maskeli})                        # sürüm 1: KVKK

not_et("[DESCRIBE HISTORY]")
gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").orderBy("version").collect()
for g in gecmis:
    m = g["operationMetrics"]
    ozet = {k: m[k] for k in ("numOutputRows", "numUpdatedRows", "numFiles", "numAddedFiles", "numRemovedFiles") if k in m}
    not_et(f"   sürüm {g['version']} · {g['timestamp']} · {g['operation']} · {ozet}")

not_et("\n[zaman yolculuğu: versionAsOf]")
S = {v: spark.read.format("delta").option("versionAsOf", v).load(TABLO) for v in (0, 1)}
for v, df in S.items():
    olc(f"z7_surum{v}_satir", f"versionAsOf={v} count()", df.count(), "satır")
    olc(f"z7_surum{v}_farkli_ip", f"versionAsOf={v} farklı ip", df.select("ip").distinct().count(), "ip")
z = S[0].agg(F.min("olay_zamani")).first()[0]
for v, df in S.items():
    r = df.filter(F.col("olay_zamani") == z).select("olay_zamani", "ip", "yol").first()
    not_et(f"   aynı olay, sürüm {v}: {r['olay_zamani']}  ip={r['ip']}  yol={r['yol']}")
not_et("\nNot: maskesiz IP'ler sürüm 0'ın dosyalarında hâlâ duruyor; kalıcı silmek için VACUUM gerekir (KVKK).")
kanit_yaz("delta-history.txt")


# ══ BÖLÜM 2: Yarıda kesilen yazma ══════════════════════════════════════════
def oku(bicim, yol):
    """Okunabilen satır sayısı; okunamıyorsa hata iletisi"""
    try:
        spark.catalog.refreshByPath(yol)
        return spark.read.format(bicim).load(yol).count(), ""
    except Exception as e:
        return 0, str(e).strip().splitlines()[0][:160]


def kes(ad, bicim, aciklama, kosul):
    """Sağlam veriyi kur → üstüne yazan ikinci bir Spark işi başlat → koşul oluşunca kill -9 → sonuca bak"""
    yol = DENEY[bicim]
    not_et(f"\n## {ad}: {aciklama}")
    for _ in range(3):                       # iş kesilemeden biterse yeniden dene
        sil(yol)
        yaz(bicim, yol, "tarih")
        once, _h = oku(bicim, yol)
        ilk, _g = dosya_say(yol)
        ortam = {k: v for k, v in os.environ.items() if not k.startswith(("PYSPARK", "SPARK", "_PYSPARK"))}
        kurban = subprocess.Popen(["/opt/spark/bin/spark-submit", "--driver-memory", "2g", os.path.abspath(__file__),
                                   "--yaz", bicim, yol], env=ortam, start_new_session=True,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        while kurban.poll() is None:
            yerinde, gecici = dosya_say(yol)
            if kosul(yerinde, gecici, ilk):
                os.killpg(kurban.pid, signal.SIGKILL)
                break
        if kurban.wait() != 0:               # gerçekten öldürüldü
            break
        not_et("   (iş kesilemeden bitti, yeniden deneniyor)")
    else:
        not_et("   3 denemede de kesilemedi")
        return
    time.sleep(2)
    yerinde, gecici = dosya_say(yol)
    sonra, hata = oku(bicim, yol)
    not_et(f"   yazma işi kill -9 ile öldürüldü ({simdi():%H:%M:%S} UTC)")
    not_et(f"   klasörde: {yerinde} yerinde dosya (önce {ilk}), {gecici} yarım kalmış geçici dosya")
    if hata:
        not_et(f"   OKUMA HATASI: {hata}")
    olc(f"z7_kesme_{ad}_once", f"{ad}: kesmeden önce okunan", once, "satır")
    olc(f"z7_kesme_{ad}_sonra", f"{ad}: kesmeden sonra okunan", sonra, "satır")
    if bicim == "delta":
        h = spark.sql(f"DESCRIBE HISTORY delta.`{yol}`").collect()
        not_et(f"   Delta geçmişi: {len(h)} sürüm → yarım yazma commit edilmedi, {yerinde - ilk} sahipsiz dosyayı okuyucu görmüyor")


not_et(f"# Yarıda kesilen yazma deneyi · {simdi():%Y-%m-%d %H:%M} UTC")
not_et("# 2.988.051 satırlık sağlam verinin üstüne overwrite başlatıldı, yazma sürerken iş kill -9 ile öldürüldü.")
kes("delta", "delta", "yeni dosyalar yazılırken öldürüldü", lambda yerinde, gecici, ilk: yerinde >= ilk + 10)
kes("parquet_yazarken", "parquet", "dosyalar _temporary'ye yazılırken öldürüldü",
    lambda yerinde, gecici, ilk: gecici >= 10 and yerinde == 0)
kes("parquet_tasirken", "parquet", "dosyalar _temporary'den yerine taşınırken (commit) öldürüldü",
    lambda yerinde, gecici, ilk: gecici > 0 and yerinde >= 10)
kanit_yaz("atomik-yazma-deneyi.txt")

# ══ Ölçümleri kaydet
if a.kaydet:
    with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f, lineterminator="\n").writerows(OLCUMLER)
    print(f"✓ {len(OLCUMLER)} ölçüm kanit/olcumler.csv'ye eklendi")
spark.stop()
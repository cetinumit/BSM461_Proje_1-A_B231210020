# -*- coding: utf-8 -*-
"""Akışın yazdığı kayan pencereleri Kafka'nın tamamıyla karşılaştırır (hiç sabit pencere kapanmamış kısa koşular için).

  docker compose exec spark spark-submit --driver-memory 3g is/pencere_farki.py --deney tepe-10x-rocksdb --konu web-loglari-tepe
"""
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--deney", required=True)
ap.add_argument("--konu", required=True)
a = ap.parse_args()
spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
SEMA = "olay_zamani STRING, ip STRING, yontem STRING, yol STRING, durum INT, bayt LONG, sure_ms DOUBLE, ajan STRING"
ALANLAR = [s.split()[0] for s in SEMA.split(", ")]

kafka = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", a.konu)
         .option("startingOffsets", "earliest").load()
         .select(F.from_json(F.col("value").cast("string"), SEMA).alias("o")).select("o.*")
         .dropna().dropDuplicates(ALANLAR))
beklenen = (kafka.groupBy(F.window(F.to_timestamp("olay_zamani"), "5 minutes", "1 minute").start.alias("p"))
            .agg(F.count("*").alias("beklenen")))
yazilan = (spark.read.parquet(f"s3a://islenmis/akis/log/{a.deney}/hata_orani")
           .select(F.col("pencere_baslangic").alias("p"), F.col("olay_sayisi").cast("long").alias("sayilan"),
                   (F.col("yazilma_zamani").cast("double") - F.col("pencere_baslangic").cast("double")).alias("sure")))
r = yazilan.join(beklenen, "p", "left").orderBy("p").collect()
for x in r:
    print(f"{x.p}  beklenen {x.beklenen}  sayılan {x.sayilan}  yazılma {x.sure:.0f} sn")
print(f"pencere {len(r)} · beklenen toplam {sum(x.beklenen for x in r)} · en büyük fark {max(abs(x.beklenen - x.sayilan) for x in r)} · "
      f"en uzun süre {max(x.sure for x in r):.1f} sn")
spark.stop()

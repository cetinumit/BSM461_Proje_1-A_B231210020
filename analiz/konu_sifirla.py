# -*- coding: utf-8 -*-
"""Bir akış deneyinden önce Kafka konusunu siler ve aynı bölüm sayısıyla yeniden açar (K13: temiz konu).

  docker compose exec araclar python analiz/konu_sifirla.py               # web-loglari, 6 bölüm (kanit/kafka-konu.txt)
  docker compose exec araclar python analiz/konu_sifirla.py --bolum 6 --konu web-loglari
Eşdeğeri: kafka-topics.sh --delete … ve --create … --partitions 6 --replication-factor 1 (yönerge Adım 11.1)
"""
import argparse, sys, time
sys.path.insert(0, "/kit/araclar")
from ortak import KAFKA
from confluent_kafka.admin import AdminClient, NewTopic

ap = argparse.ArgumentParser()
ap.add_argument("--konu", default="web-loglari")
ap.add_argument("--bolum", type=int, default=6)
a = ap.parse_args()
ad = AdminClient({"bootstrap.servers": KAFKA})
if a.konu in ad.list_topics(timeout=10).topics:
    ad.delete_topics([a.konu])[a.konu].result()
    while a.konu in ad.list_topics(timeout=10).topics:      # silme tamamlanana kadar bekle
        time.sleep(1)
    print(f"silindi: {a.konu}")
for _ in range(30):
    try:
        ad.create_topics([NewTopic(a.konu, num_partitions=a.bolum, replication_factor=1)])[a.konu].result()
        break
    except Exception as e:                                  # silme broker'da henüz bitmediyse
        if "already exists" not in str(e) and "marked for deletion" not in str(e):
            raise
        time.sleep(1)
for _ in range(30):                                         # üst veri (metadata) yayılana kadar bekle
    m = ad.list_topics(a.konu, timeout=10).topics.get(a.konu)
    if m is not None and len(m.partitions) == a.bolum:
        break
    time.sleep(1)
print(f"açıldı: {a.konu} · {len(m.partitions)} bölüm")

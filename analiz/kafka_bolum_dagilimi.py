# -*- coding: utf-8 -*-
"""Z8 — Kafka konusu için bölüm sayısı adaylarını ölçer.

Üretici (araclar/uretici.py) confluent_kafka = librdkafka kullanıyor ve anahtar olarak ip veriyor. librdkafka'nın
varsayılan bölümleyicisi "consistent_random": anahtarlı mesajı  crc32(anahtar baytları) % bölüm_sayısı  bölümüne
yazar (Java istemcisinin murmur2'si DEĞİL — ilk denemede murmur2 ile 1.054 mesajın yalnız 278'i tuttu). Bu betik toplu verideki
(s3://ham/log/, 200.000 olay) ip dağılımını aday bölüm sayılarına uygular: en dolu bölüm ÷ ortalama.
--dogrula KONU ile de konudaki gerçek mesajların bölümünün bu formülle aynı olduğunu denetler.

  docker compose exec araclar python analiz/kafka_bolum_dagilimi.py [--kaydet]
  docker compose exec araclar python analiz/kafka_bolum_dagilimi.py --dogrula web-loglari
"""
import argparse, csv, json, os, sys, zlib
from collections import Counter
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from ortak import KAFKA, s3


def bolum(anahtar: str, n: int) -> int:
    """librdkafka consistent_random: crc32(anahtar) % n (anahtar boşsa rastgele — üreticide hiç boş değil)."""
    return zlib.crc32(anahtar.encode("utf-8")) % n


ap = argparse.ArgumentParser()
ap.add_argument("--adaylar", default="1,3,6,8,12")
ap.add_argument("--kaydet", action="store_true")
ap.add_argument("--dogrula", default=None, help="konu adı: gerçek mesajların bölümünü formülle karşılaştır")
a = ap.parse_args()
OLCUMLER = []


def olc(ne, yontem, sonuc, birim):
    OLCUMLER.append([datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"), ne, yontem, 1, sonuc, birim])
    print(f"   · {ne}: {sonuc} {birim}")


if a.dogrula:
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": "bolum-dogrula", "enable.auto.commit": False})
    meta = c.list_topics(a.dogrula, timeout=10).topics[a.dogrula]
    n = len(meta.partitions)
    tps = [TopicPartition(a.dogrula, p, 0) for p in meta.partitions]
    sonlar = {tp.partition: c.get_watermark_offsets(tp, timeout=10)[1] for tp in tps}
    c.assign(tps)
    tutan = tutmayan = okunan = 0
    bitti = {p for p, s in sonlar.items() if s == 0}
    while len(bitti) < n:
        m = c.poll(5)
        if m is None:
            break
        if m.error():
            continue
        okunan += 1
        if bolum((m.key() or b"").decode(), n) == m.partition():
            tutan += 1
        else:
            tutmayan += 1
        if m.offset() + 1 >= sonlar[m.partition()]:
            bitti.add(m.partition())
    c.close()
    print(f"{a.dogrula}: {n} bölüm · {okunan} mesaj · formülle aynı bölüm: {tutan} · farklı: {tutmayan}")
    sys.exit(0 if tutmayan == 0 else 1)

istemci = s3()
anahtarlar = [o["Key"] for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket="ham", Prefix="log/")
              for o in sayfa.get("Contents", [])]
ipler = Counter()
for k in anahtarlar:
    for s in istemci.get_object(Bucket="ham", Key=k)["Body"].read().decode("utf-8").splitlines():
        if s.strip():
            ipler[str(json.loads(s).get("ip", ""))] += 1       # üretici gibi: eksik → "", null → "None"
N = sum(ipler.values())
print(f"{N:,} olay · {len(ipler)} farklı anahtar (ip)")
for n in [int(x) for x in a.adaylar.split(",")]:
    dolu = [0] * n
    for ip, c in ipler.items():
        dolu[bolum(ip, n)] += c
    oran = max(dolu) / (N / n)
    print(f"\n[{n} bölüm] {dolu}")
    olc(f"z8_kafka_{n}bolum_en_dolu_ort", f"kafka_bolum_dagilimi.py: crc32(ip)%{n} (librdkafka) ile 200.000 toplu olay; en dolu / ortalama",
        round(oran, 3), "oran")

if a.kaydet:
    yol = "/kit/kanit/olcumler.csv"
    with open(yol, "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows(OLCUMLER)
    print(f"\n✓ {len(OLCUMLER)} ölçüm {yol} dosyasına eklendi")

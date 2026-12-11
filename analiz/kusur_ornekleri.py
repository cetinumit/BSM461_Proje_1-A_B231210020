# -*- coding: utf-8 -*-
"""Şablon 1 (log) verisindeki dört bilinçli kusuru sayar ve her biri için gerçek bir örnek gösterir.

  1) çarpık anahtar  — birkaç IP olayların çoğunu üretiyor mu?        (toplu veri: s3://ham/log/)
  2) geç olay        — olay_zamani, Kafka'ya yazılma anından ne kadar geride? (akış verisi: web-loglari konusu)
  3) tekrar          — birebir aynı satır/mesaj kaç kez var?           (ikisinde de)
  4) kirli kayıt     — eksik alan ya da null değer                     (ikisinde de)

Çalıştırma (depo kökünden):
  docker compose exec araclar python analiz/kusur_ornekleri.py            # yalnızca yazdırır
  docker compose exec araclar python analiz/kusur_ornekleri.py --kaydet   # sayımları kanit/olcumler.csv'ye ekler

Önce veri üretilmiş olmalı:
  toplu: docker compose exec araclar python araclar/uretici.py --grup B231210020 --sablon log --toplu 200000 --gun 2
  akış : docker compose exec araclar python araclar/uretici.py --grup B231210020 --sablon log --hiz 5 --sure 10
"""
import argparse, csv, json, os, sys
from collections import Counter
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from ortak import KAFKA, s3

ALANLAR = ["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]
OLCUM_DOSYASI = "/kit/kanit/olcumler.csv"
OLCUMLER = []


def olc(ne, yontem, sonuc, birim):
    OLCUMLER.append([datetime.now().strftime("%Y-%m-%d %H:%M"), ne, yontem, 1, sonuc, birim])
    print(f"   · {ne}: {sonuc} {birim}")


def zaman(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def kirli_mi(o):
    eksik = [a for a in ALANLAR if a not in o]
    bos = [a for a in ALANLAR if a in o and o[a] is None]
    return eksik, bos


# ───────────────────────────────────────────── toplu veri (S3)
def toplu_oku():
    c = s3()
    anahtarlar = [o["Key"] for sayfa in c.get_paginator("list_objects_v2").paginate(Bucket="ham", Prefix="log/")
                  for o in sayfa.get("Contents", [])]
    satirlar = []
    for k in sorted(anahtarlar):
        govde = c.get_object(Bucket="ham", Key=k)["Body"].read().decode("utf-8")
        satirlar += [s for s in govde.split("\n") if s.strip()]
    ip_bilgisi = {}
    try:
        govde = c.get_object(Bucket="ham", Key="boyut/log/ip_bilgisi.csv")["Body"].read().decode("utf-8")
        for r in csv.DictReader(govde.splitlines()):
            ip_bilgisi[r["ip"]] = r
    except Exception as e:                                  # boyut tablosu yoksa çarpıklık yine sayılır
        print(f"   (ip_bilgisi.csv okunamadı: {e})")
    return anahtarlar, satirlar, ip_bilgisi


def toplu_analiz():
    print("\n=== TOPLU VERİ (s3://ham/log/) ===")
    dosyalar, satirlar, ip_bilgisi = toplu_oku()
    if not satirlar:
        print("   toplu veri yok — önce uretici.py --toplu çalıştırın")
        return
    n = len(satirlar)
    print(f"   {len(dosyalar)} dosya, {n:,} satır")
    olc("toplu_satir_sayisi", "kusur_ornekleri.py: s3://ham/log/ satır sayımı", n, "satır")
    olaylar = [json.loads(s) for s in satirlar]

    # 1) çarpık anahtar
    ipler = Counter(o.get("ip") for o in olaylar if o.get("ip") is not None)
    farkli = len(ipler)
    en_cok = ipler.most_common(15)
    pay1 = en_cok[0][1] / n * 100
    pay10 = sum(c for _, c in en_cok[:10]) / n * 100
    print("\n[1] ÇARPIK ANAHTAR (ip)")
    olc("toplu_farkli_ip", "kusur_ornekleri.py: Counter(ip)", farkli, "ip")
    olc("toplu_en_cok_ip_payi", f"kusur_ornekleri.py: en sık ip ({en_cok[0][0]}) / toplam", round(pay1, 2), "%")
    olc("toplu_ilk10_ip_payi", "kusur_ornekleri.py: en sık 10 ip / toplam", round(pay10, 2), "%")
    print("   en çok istek atan 5 IP:")
    for ip, c in en_cok[:5]:
        b = ip_bilgisi.get(ip, {})
        print(f"     {ip:<18} {c:>7,} olay  (%{c / n * 100:.2f})  ulke={b.get('ulke', '?')} kurum={b.get('kurum_turu', '?')}")

    # 3) tekrar
    sayac = Counter(satirlar)
    tekrar_fazla = sum(c - 1 for c in sayac.values() if c > 1)
    print("\n[3] TEKRAR (birebir aynı satır)")
    olc("toplu_tekrar_fazlasi", "kusur_ornekleri.py: Counter(satır) içinde (adet-1) toplamı", tekrar_fazla, "satır")
    olc("toplu_tekrar_orani", "kusur_ornekleri.py: tekrar_fazlasi / satır", round(tekrar_fazla / n * 100, 3), "%")
    ornek = next((s for s, c in sayac.items() if c > 1), None)
    if ornek:
        print(f"   örnek ({sayac[ornek]} kez): {ornek}")

    # 4) kirli kayıt
    kirli = [(o, *kirli_mi(o)) for o in olaylar]
    kirli = [k for k in kirli if k[1] or k[2]]
    eksik_n = sum(1 for k in kirli if k[1])
    bos_n = sum(1 for k in kirli if k[2])
    print("\n[4] KİRLİ KAYIT")
    olc("toplu_kirli_kayit", "kusur_ornekleri.py: eksik alan ya da null değer içeren satır", len(kirli), "satır")
    olc("toplu_kirli_eksik_alan", "kusur_ornekleri.py: alanı hiç olmayan satır", eksik_n, "satır")
    olc("toplu_kirli_null_deger", "kusur_ornekleri.py: alanı null olan satır", bos_n, "satır")
    olc("toplu_kirli_orani", "kusur_ornekleri.py: kirli / satır", round(len(kirli) / n * 100, 3), "%")
    alan_say = Counter(a for k in kirli for a in k[1] + k[2])
    print(f"   alan bazında: {dict(alan_say)}")
    for k in [x for x in kirli if x[1]][:1] + [x for x in kirli if x[2]][:1]:
        print(f"   örnek (eksik={k[1]}, null={k[2]}): {json.dumps(k[0], ensure_ascii=False)}")

    # olay boyutu (Z1 için)
    ort = sum(len(s.encode("utf-8")) for s in satirlar) / n
    olc("toplu_ort_olay_boyutu", "kusur_ornekleri.py: JSON satırı UTF-8 bayt ortalaması (toplu)", round(ort, 1), "bayt")


# ───────────────────────────────────────────── akış verisi (Kafka)
def akis_oku(konu):
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": "kusur-analiz", "enable.auto.commit": False,
                  "auto.offset.reset": "earliest"})
    meta = c.list_topics(konu, timeout=10).topics.get(konu)
    if meta is None or not meta.partitions:
        return []
    bolumler = [TopicPartition(konu, p, 0) for p in meta.partitions]
    sonlar = {p.partition: c.get_watermark_offsets(p, timeout=10)[1] for p in bolumler}
    c.assign(bolumler)
    mesajlar, bitti = [], {p for p, son in sonlar.items() if son == 0}
    while len(bitti) < len(sonlar):
        m = c.poll(5)
        if m is None:
            break
        if m.error():
            continue
        mesajlar.append((m.partition(), m.offset(), m.timestamp()[1], (m.key() or b"").decode(), m.value().decode("utf-8")))
        if m.offset() + 1 >= sonlar[m.partition()]:
            bitti.add(m.partition())
    c.close()
    return mesajlar


def akis_analiz(konu):
    print(f"\n=== AKIŞ VERİSİ (Kafka '{konu}') ===")
    mesajlar = akis_oku(konu)
    if not mesajlar:
        print("   konuda mesaj yok — önce uretici.py --hiz … --sure … çalıştırın")
        return
    n = len(mesajlar)
    print(f"   {n} mesaj, bölümlere göre: {dict(Counter(m[0] for m in mesajlar))}")
    olc("akis_mesaj_sayisi", f"kusur_ornekleri.py: '{konu}' baştan sona okunan mesaj", n, "mesaj")

    # 2) geç olay: Kafka zaman damgası (üreticinin gönderdiği an) − olay_zamani
    gecikmeler = []
    for p, off, ts, anah, deger in mesajlar:
        o = json.loads(deger)
        gecikme = ts / 1000 - zaman(o["olay_zamani"]).timestamp()
        gecikmeler.append((gecikme, p, off, deger))
    gec = [g for g in gecikmeler if g[0] >= 30]               # üretici geç olayı en az 30 sn geriye atar
    print("\n[2] GEÇ OLAY (Kafka zaman damgası − olay_zamani ≥ 30 sn)")
    olc("akis_gec_olay", "kusur_ornekleri.py: Kafka ts − olay_zamani ≥ 30 sn olan mesaj", len(gec), "mesaj")
    olc("akis_gec_orani", "kusur_ornekleri.py: geç / mesaj", round(len(gec) / n * 100, 2), "%")
    if gec:
        en = max(gec)
        olc("akis_en_buyuk_gecikme", "kusur_ornekleri.py: max(Kafka ts − olay_zamani)", round(en[0] / 60, 2), "dk")
        print(f"   örnek (bölüm {en[1]}, offset {en[2]}, {en[0]:.0f} sn geç): {en[3]}")
    zamaninda = [g[0] for g in gecikmeler if g[0] < 30]
    if zamaninda:
        print(f"   zamanında gelenlerde gecikme: en fazla {max(zamaninda):.2f} sn")

    # 3) tekrar
    sayac = Counter(m[4] for m in mesajlar)
    tekrar_fazla = sum(c - 1 for c in sayac.values() if c > 1)
    print("\n[3] TEKRAR (birebir aynı mesaj)")
    olc("akis_tekrar_fazlasi", "kusur_ornekleri.py: Counter(mesaj) içinde (adet-1) toplamı", tekrar_fazla, "mesaj")
    ornek = next((s for s, c in sayac.items() if c > 1), None)
    if ornek:
        print(f"   örnek ({sayac[ornek]} kez): {ornek}")

    # 4) kirli
    kirli = [(m, *kirli_mi(json.loads(m[4]))) for m in mesajlar]
    kirli = [k for k in kirli if k[1] or k[2]]
    print("\n[4] KİRLİ KAYIT")
    olc("akis_kirli_kayit", "kusur_ornekleri.py: eksik alan ya da null değer içeren mesaj", len(kirli), "mesaj")
    for k in kirli[:2]:
        print(f"   örnek (eksik={k[1]}, null={k[2]}): {k[0][4]}")

    # 1) çarpık anahtar: bölüm dağılımı
    print("\n[1] ÇARPIK ANAHTAR (akış: anahtar=ip)")
    anahtarlar = Counter(m[3] for m in mesajlar)
    ip, c = anahtarlar.most_common(1)[0]
    olc("akis_en_cok_ip_payi", f"kusur_ornekleri.py: en sık anahtar ({ip}) / mesaj", round(c / n * 100, 2), "%")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--konu", default="web-loglari")
    ap.add_argument("--kaydet", action="store_true", help="ölçümleri kanit/olcumler.csv'ye ekle")
    ap.add_argument("--yalniz", choices=["toplu", "akis"], default=None)
    a = ap.parse_args()
    if a.yalniz != "akis":
        toplu_analiz()
    if a.yalniz != "toplu":
        akis_analiz(a.konu)
    if a.kaydet and OLCUMLER:
        yeni = not os.path.exists(OLCUM_DOSYASI)
        with open(OLCUM_DOSYASI, "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            if yeni:
                w.writerow(["tarih", "ne", "komut_yontem", "tekrar_sayisi", "sonuc", "birim"])
            w.writerows(OLCUMLER)
        print(f"\n✓ {len(OLCUMLER)} ölçüm {OLCUM_DOSYASI} dosyasına eklendi")


if __name__ == "__main__":
    main()

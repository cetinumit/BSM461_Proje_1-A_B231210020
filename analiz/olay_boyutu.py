# -*- coding: utf-8 -*-
"""Bir JSONL örneğindeki her satırın geçerli JSON olduğunu ve şablon 1 alanlarını içerdiğini denetler,
ortalama olay boyutunu (UTF-8 bayt, satır sonu hariç) ölçer.

  docker compose exec araclar python analiz/olay_boyutu.py paylasim/ornek_loglar.jsonl [--kaydet]
"""
import argparse, csv, json, os, statistics
from datetime import datetime

ALANLAR = ["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]
OLCUM_DOSYASI = "kanit/olcumler.csv"

ap = argparse.ArgumentParser()
ap.add_argument("dosya")
ap.add_argument("--kaydet", action="store_true", help="sonucu kanit/olcumler.csv'ye ekle")
a = ap.parse_args()

satirlar = [s for s in open(a.dosya, encoding="utf-8").read().split("\n") if s.strip()]
gecersiz, eksik, bos = 0, 0, 0
for s in satirlar:
    try:
        o = json.loads(s)
    except json.JSONDecodeError:
        gecersiz += 1
        continue
    eksik += any(k not in o for k in ALANLAR)
    bos += any(o.get(k, 0) is None for k in ALANLAR)
boyutlar = [len(s.encode("utf-8")) for s in satirlar]
ort = statistics.mean(boyutlar)
print(f"satır: {len(satirlar)} · geçersiz JSON: {gecersiz} · eksik alanlı: {eksik} · null değerli: {bos}")
print(f"olay boyutu (bayt): ort {ort:.1f} · en az {min(boyutlar)} · en çok {max(boyutlar)} · medyan {statistics.median(boyutlar)}")

if a.kaydet:
    yeni = not os.path.exists(OLCUM_DOSYASI)
    with open(OLCUM_DOSYASI, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["tarih", "ne", "komut_yontem", "tekrar_sayisi", "sonuc", "birim"])
        w.writerow([datetime.now().strftime("%Y-%m-%d %H:%M"), "akis_ort_olay_boyutu",
                    f"analiz/olay_boyutu.py {a.dosya} ({len(satirlar)} Kafka mesajı; JSON satırı UTF-8 bayt ortalaması)",
                    1, round(ort, 1), "bayt"])
    print(f"✓ {OLCUM_DOSYASI} dosyasına eklendi")

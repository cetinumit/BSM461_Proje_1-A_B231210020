# -*- coding: utf-8 -*-
"""Z9 — Elasticsearch indekslerini is/es_mapping.json'daki açık eşlemeyle kurar ve toplu log verisini yükler.

  docker compose --profile arama --profile pano up -d
  docker compose exec araclar python is/es_yukle.py [--kaydet]

Yükleme: s3://ham/log/ (200.000 satır) → kirli kayıtlar atılır → 8 alanın tamamına göre tekilleştirilir (K13)
→ ip_bilgisi.csv ile birleştirilir (ulke, kurum_turu) → ip MASKELENİR (son oktet 0; KVKK — ham ip ES'ye gitmez)
→ _bulk. Belge kimliği = 8 alanın sha1'i: aynı komut iki kez çalışınca belge sayısı ikiye katlanmaz (idempotent).
akis-5xx ve akis-yavas-yol indeksleri boş kurulur; akış işi (is/akis_log.py --es) doldurur.
"""
import argparse, csv, hashlib, json, sys, time
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from elasticsearch import Elasticsearch, helpers
from ortak import ES_ADRES, s3

ap = argparse.ArgumentParser()
ap.add_argument("--kaydet", action="store_true")
ap.add_argument("--yalniz-indeks", action="store_true", help="indeksleri kur, veri yükleme")
a = ap.parse_args()

ALANLAR = ["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]
es = Elasticsearch(ES_ADRES, request_timeout=120)
AYAR = json.load(open("/kit/is/es_mapping.json", encoding="utf-8"))
for ad, ayar in AYAR.items():
    if es.indices.exists(index=ad):
        es.indices.delete(index=ad)
    es.indices.create(index=ad, settings=ayar["settings"], mappings=ayar["mappings"])
    print(f"✓ indeks kuruldu: {ad}")
if a.yalniz_indeks:
    sys.exit(0)

c = s3()
anahtarlar = sorted(o["Key"] for sayfa in c.get_paginator("list_objects_v2").paginate(Bucket="ham", Prefix="log/")
                    for o in sayfa.get("Contents", []))
satirlar = [s for k in anahtarlar for s in c.get_object(Bucket="ham", Key=k)["Body"].read().decode("utf-8").splitlines() if s.strip()]
ip_bilgisi = {r["ip"]: r for r in csv.DictReader(
    c.get_object(Bucket="ham", Key="boyut/log/ip_bilgisi.csv")["Body"].read().decode("utf-8").splitlines())}

kirli = tekrar = 0
gorulen, belgeler = set(), []
for s in satirlar:
    o = json.loads(s)
    if any(o.get(k) is None for k in ALANLAR):
        kirli += 1
        continue
    kimlik = hashlib.sha1(json.dumps([o[k] for k in ALANLAR], ensure_ascii=False).encode()).hexdigest()
    if kimlik in gorulen:
        tekrar += 1
        continue
    gorulen.add(kimlik)
    yol = o["yol"]
    parca = yol.rsplit("/", 1)
    kalip = parca[0] + "/{n}" if len(parca) == 2 and parca[1].isdigit() else yol
    b = ip_bilgisi.get(o["ip"], {})
    belgeler.append({"_index": "web-loglari", "_id": kimlik, "_source": {
        "olay_zamani": o["olay_zamani"], "ip_maskeli": o["ip"].rsplit(".", 1)[0] + ".0",
        "yontem": o["yontem"], "yol": yol, "yol_kalibi": kalip, "durum": o["durum"],
        "durum_sinifi": f"{o['durum'] // 100}xx", "bayt": o["bayt"], "sure_ms": o["sure_ms"], "ajan": o["ajan"],
        "bot": o["ajan"].startswith(("Googlebot", "curl")), "ulke": b.get("ulke"), "kurum_turu": b.get("kurum_turu")}})
print(f"{len(satirlar):,} satır → kirli {kirli} · tekrar {tekrar} · yüklenecek {len(belgeler):,}")

t0 = time.perf_counter()
ok, hatalar = helpers.bulk(es, belgeler, chunk_size=5000, raise_on_error=False)
es.indices.refresh(index="web-loglari")
sure = time.perf_counter() - t0
sayi = es.count(index="web-loglari")["count"]
boyut = es.indices.stats(index="web-loglari", metric="store")["indices"]["web-loglari"]["primaries"]["store"]["size_in_bytes"]
print(f"✓ bulk: {ok:,} belge, hata {len(hatalar)}, {sure:.1f} sn ({ok / sure:,.0f} belge/s) · indeksteki belge {sayi:,} · "
      f"indeks boyutu {boyut / 1e6:.1f} MB")

if a.kaydet:
    t = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    y = "is/es_yukle.py: s3://ham/log/ → temiz + tekil + ip_bilgisi join + ip maskeli → helpers.bulk(chunk 5000)"
    with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows([
            [t, "z9_es_kirli_atilan", y, 1, kirli, "satır"],
            [t, "z9_es_tekrar_atilan", y, 1, tekrar, "satır"],
            [t, "z9_es_yuklenen_belge", y + " · es.count()", 1, sayi, "belge"],
            [t, "z9_es_bulk_suresi", y + " · perf_counter (refresh dahil)", 1, round(sure, 1), "sn"],
            [t, "z9_es_bulk_hizi", y, 1, round(ok / sure), "belge/s"],
            [t, "z9_es_indeks_boyutu", "indices.stats store.size_in_bytes (primaries)", 1, round(boyut / 1e6, 1), "MB"],
        ])
    print("✓ ölçümler kanit/olcumler.csv'ye eklendi")

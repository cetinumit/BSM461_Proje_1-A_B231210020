# -*- coding: utf-8 -*-
"""Toplu hattın sonuç tablolarını (K1, analiz/sonuc_*.csv) Elasticsearch'e yükler ve bir servis sorgusunu ölçer (G17).

  docker compose exec araclar python is/es_toplu_yukle.py [--tekrar 100] [--kaydet] [--md kanit/es-sorgular.md]

İndeksler: toplu-ozet-saatlik, toplu-ozet-5xx-yol, toplu-ozet-5xx-kurum, toplu-ozet-gun-saat.
Açık eşleme (dynamic: strict). _id = tablonun anahtar sütunları → yeniden yüklemede aynı belgeler üzerine yazılır.
Sorgu (100 kez, request_cache=false, 5 ısınma): her günün en yüksek 5xx oranlı saati — 14 günlük patlama saatini
servis deposundan okumak (terms gün → top_hits oran'a göre azalan, 1 belge).
"""
import argparse, csv, json, statistics, sys, time
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from elasticsearch import Elasticsearch, helpers
from ortak import ES_ADRES

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=100)
ap.add_argument("--kaydet", action="store_true")
ap.add_argument("--md", default=None, help="sonucu bu md dosyasının sonuna ekle (/kit altına göre)")
a = ap.parse_args()
es = Elasticsearch(ES_ADRES, request_timeout=30)

SAYI = {"istek": {"type": "long"}, "hata_5xx": {"type": "long"}, "oran_5xx_yuzde": {"type": "float"}}
TABLOLAR = {   # dosya → (indeks, anahtar sütunlar, anahtar alan türleri)
    "sonuc_saatlik.csv":   ("toplu-ozet-saatlik",   ["saat_tr"],           {"saat_tr": {"type": "byte"}}),
    "sonuc_5xx_yol.csv":   ("toplu-ozet-5xx-yol",   ["yol_kalibi"],        {"yol_kalibi": {"type": "keyword"}}),
    "sonuc_5xx_kurum.csv": ("toplu-ozet-5xx-kurum", ["kurum_turu"],        {"kurum_turu": {"type": "keyword"}}),
    "sonuc_gun_saat.csv":  ("toplu-ozet-gun-saat",  ["gun_tr", "saat_tr"], {"gun_tr": {"type": "date", "format": "yyyy-MM-dd"},
                                                                            "saat_tr": {"type": "byte"}}),
}
t = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
OLC, MD = [], []

for dosya, (indeks, anahtar, turler) in TABLOLAR.items():
    satirlar = list(csv.DictReader(open(f"/kit/analiz/{dosya}", encoding="utf-8")))
    if es.indices.exists(index=indeks):
        es.indices.delete(index=indeks)
    es.indices.create(index=indeks, settings={"number_of_shards": 1, "number_of_replicas": 0},
                      mappings={"dynamic": "strict", "properties": {**turler, **SAYI}})
    def belge(r):
        d = {k: (int(v) if turler.get(k, SAYI.get(k, {})).get("type") in ("long", "byte") else
                 float(v) if k in SAYI else v) for k, v in r.items()}
        return {"_index": indeks, "_id": "|".join(r[k] for k in anahtar), "_source": d}
    ok, hata = helpers.bulk(es, (belge(r) for r in satirlar), raise_on_error=False, refresh="wait_for")
    n = es.count(index=indeks)["count"]
    print(f"✓ {indeks}: CSV {len(satirlar)} satır → bulk {ok}, hata {len(hata)}, indekste {n} belge")
    assert n == len(satirlar), (indeks, n, len(satirlar))
    OLC += [[t, f"z9_toplu_{indeks.replace('toplu-ozet-', '').replace('-', '_')}_belge",
             f"is/es_toplu_yukle.py: analiz/{dosya} ({len(satirlar)} satır) → {indeks} count", 1, n, "belge"]]

GOVDE = {"size": 0, "aggs": {"gun": {"terms": {"field": "gun_tr", "size": 31, "order": {"_key": "asc"}},
         "aggs": {"tepe": {"top_hits": {"size": 1, "sort": [{"oran_5xx_yuzde": "desc"}],
                                         "_source": ["saat_tr", "oran_5xx_yuzde", "istek"]}}}}}}
I = "toplu-ozet-gun-saat"
for _ in range(5):
    es.search(index=I, request_cache=False, **GOVDE)
istemci, took = [], []
for _ in range(a.tekrar):
    t0 = time.perf_counter()
    r = es.search(index=I, request_cache=False, **GOVDE)
    istemci.append((time.perf_counter() - t0) * 1000)
    took.append(r["took"])
istemci.sort(); took.sort()
p = lambda d, q: d[min(len(d) - 1, int(round(q * (len(d) - 1))))]
s = {"istemci_p50": round(statistics.median(istemci), 2), "istemci_p99": round(p(istemci, 0.99), 2),
     "istemci_max": round(istemci[-1], 2), "took_p50": statistics.median(took), "took_p99": p(took, 0.99)}
gunler = [(b["key_as_string"], b["tepe"]["hits"]["hits"][0]["_source"]) for b in r["aggregations"]["gun"]["buckets"]]
print(f"[toplu patlama saati] {s}")
for g, x in gunler:
    print(f"   {g}  en yüksek saat {x['saat_tr']:>2} (TR)  oran %{x['oran_5xx_yuzde']}  istek {x['istek']}")
y = f"es_toplu_yukle.py: toplu-ozet-gun-saat, terms gün + top_hits (her günün en yüksek 5xx saati), {a.tekrar} çağrı, request_cache=false"
OLC += [[t, "z9_es_toplu_patlama_istemci_p50", y + " · perf_counter", a.tekrar, s["istemci_p50"], "ms"],
        [t, "z9_es_toplu_patlama_istemci_p99", y + " · perf_counter (sıralı listede 0,99 konumu)", a.tekrar, s["istemci_p99"], "ms"],
        [t, "z9_es_toplu_patlama_istemci_max", y + " · perf_counter", a.tekrar, s["istemci_max"], "ms"],
        [t, "z9_es_toplu_patlama_took_p50", y + " · yanıttaki took", a.tekrar, s["took_p50"], "ms"],
        [t, "z9_es_toplu_patlama_took_p99", y + " · yanıttaki took", a.tekrar, s["took_p99"], "ms"],
        [t, "z9_es_toplu_patlama_gun_sayisi", y + ": dönen gün kovası", 1, len(gunler), "gün"]]
if a.kaydet:
    with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows(OLC)
    print(f"✓ {len(OLC)} ölçüm kanit/olcumler.csv'ye eklendi")
if a.md:
    MD = ["", "## Toplu sonuçlar Elasticsearch'te (G17)", "",
          f"Komut: `docker compose exec araclar python is/es_toplu_yukle.py --kaydet --md {a.md}` · ölçüm zamanı (UTC) {t}", "",
          "K1'in toplu hat sonuçları (`analiz/sonuc_*.csv`) dört indekse açık eşlemeyle (`dynamic: strict`) yüklendi; "
          "`_id` = tablonun anahtar sütunları (yeniden yüklemede aynı belgeler).", "",
          "| İndeks | CSV satırı = belge |", "|---|---|"]
    MD += [f"| `{o[1].replace('z9_toplu_', 'toplu-ozet-').replace('_belge', '').replace('_', '-')}` | {o[4]} |" for o in OLC if o[1].endswith("_belge")]
    MD += ["", "Sorgu — her günün en yüksek 5xx oranlı saati (Toplu 1 bulgusunun servis deposundan okunması):", "",
           "```json", json.dumps(GOVDE, ensure_ascii=False, indent=1), "```", "",
           f"Gecikme ({a.tekrar} çağrı, request_cache=false, 5 ısınma): istemci p50 **{s['istemci_p50']} ms** · p99 **{s['istemci_p99']} ms** · "
           f"en çok {s['istemci_max']} ms · ES took p50 {s['took_p50']} ms · p99 {s['took_p99']} ms. Kartın sınırı p99 ≤ 200 ms.", "",
           "Yanıt özeti (gün → en yüksek saat, TR saati):", "", "| Gün | Saat (TR) | 5xx oranı % | İstek |", "|---|---|---|---|"]
    MD += [f"| {g} | {x['saat_tr']} | {x['oran_5xx_yuzde']} | {x['istek']} |" for g, x in gunler]
    with open(f"/kit/{a.md}", "a", encoding="utf-8") as f:
        f.write("\n".join(MD) + "\n")
    print(f"✓ {a.md} sonuna eklendi")

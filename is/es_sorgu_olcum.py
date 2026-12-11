# -*- coding: utf-8 -*-
"""Z9 — web-loglari indeksinde bir ARAMA ve bir TOPLAMA sorgusu; her biri 100 kez → p50/p99 gecikme.
Senaryo kartı: servis sorgusu p99 ≤ 200 ms (K3'ün Z6 kararına girdi).

  docker compose exec araclar python is/es_sorgu_olcum.py [--tekrar 100] [--kaydet] [--md kanit/es-sorgular.md]

Ölçüm: istemci tarafı süre (time.perf_counter, ağ + JSON dahil) ve ES'nin kendi "took" değeri.
request_cache=false: aynı sorgu 100 kez tekrarlanınca parça (shard) istek önbelleği sonucu ezberlemesin.
İlk 5 çağrı ısınma, ölçüme girmez.
"""
import argparse, csv, json, statistics, sys, time
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from elasticsearch import Elasticsearch
from ortak import ES_ADRES

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=100)
ap.add_argument("--kaydet", action="store_true")
ap.add_argument("--md", default=None)
a = ap.parse_args()
es = Elasticsearch(ES_ADRES, request_timeout=30)
I = "web-loglari"

son = es.search(index=I, size=0, aggs={"son": {"max": {"field": "olay_zamani"}}})["aggregations"]["son"]["value_as_string"]

SORGULAR = {
    "arama": {
        "aciklama": "Verideki son 1 saatte /odeme yolunda 5xx dönen istekler (en yeni 10 belge)",
        "govde": {"size": 10, "sort": [{"olay_zamani": "desc"}], "track_total_hits": True,
                  "query": {"bool": {"filter": [
                      {"term": {"yol_kalibi": "/odeme"}},
                      {"range": {"durum": {"gte": 500}}},
                      {"range": {"olay_zamani": {"gte": f"{son}||-1h", "lte": son}}}]}}},
    },
    "toplama": {
        "aciklama": "Yol kalıbı başına 5xx sayısı (terms) ve her yolda kurum türü kırılımı (Toplu 2 sorusunun ES karşılığı)",
        "govde": {"size": 0, "query": {"range": {"durum": {"gte": 500}}},
                  "aggs": {"yollar": {"terms": {"field": "yol_kalibi", "size": 5},
                                      "aggs": {"kurum": {"terms": {"field": "kurum_turu", "size": 4}}}}}},
    },
}
OLC, MD = [], []
t = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
belge = es.count(index=I)["count"]
MD += [f"# Elasticsearch sorguları (Z9) — indeks `{I}` ({belge:,} belge)", "",
       f"Komut: `docker compose exec araclar python is/es_sorgu_olcum.py --tekrar {a.tekrar} --kaydet --md kanit/es-sorgular.md`",
       f"Ölçüm zamanı (UTC): {t} · ES 8.15.3, tek düğüm, 1 parça, 0 replika · request_cache=false · ilk 5 çağrı ısınma.", "",
       "## Eşleme (mapping)", "", "`is/es_mapping.json` — `dynamic: strict` (beklenmeyen alan reddedilir).", "",
       "```json", json.dumps(es.indices.get_mapping(index=I)[I]["mappings"], ensure_ascii=False, indent=1), "```", ""]

for ad, s in SORGULAR.items():
    for _ in range(5):
        es.search(index=I, request_cache=False, **s["govde"])
    istemci, took = [], []
    for _ in range(a.tekrar):
        t0 = time.perf_counter()
        r = es.search(index=I, request_cache=False, **s["govde"])
        istemci.append((time.perf_counter() - t0) * 1000)
        took.append(r["took"])
    istemci.sort(); took.sort()
    p = lambda d, q: d[min(len(d) - 1, int(round(q * (len(d) - 1))))]
    sonuc = {"istemci_p50": round(statistics.median(istemci), 2), "istemci_p99": round(p(istemci, 0.99), 2),
             "istemci_max": round(istemci[-1], 2), "took_p50": statistics.median(took), "took_p99": p(took, 0.99)}
    print(f"[{ad}] {s['aciklama']}\n   {sonuc}")
    y = f"es_sorgu_olcum.py {ad}: {a.tekrar} çağrı, request_cache=false"
    OLC += [[t, f"z9_es_{ad}_istemci_p50", y + " · perf_counter", a.tekrar, sonuc["istemci_p50"], "ms"],
            [t, f"z9_es_{ad}_istemci_p99", y + " · perf_counter (sıralı listede 0,99 konumu)", a.tekrar, sonuc["istemci_p99"], "ms"],
            [t, f"z9_es_{ad}_istemci_max", y + " · perf_counter", a.tekrar, sonuc["istemci_max"], "ms"],
            [t, f"z9_es_{ad}_took_p50", y + " · yanıttaki took", a.tekrar, sonuc["took_p50"], "ms"],
            [t, f"z9_es_{ad}_took_p99", y + " · yanıttaki took", a.tekrar, sonuc["took_p99"], "ms"]]
    if ad == "arama":
        ozet = {"toplam_eslesen": r["hits"]["total"]["value"],
                "ilk_3": [{k: h["_source"][k] for k in ("olay_zamani", "ip_maskeli", "yol", "durum", "sure_ms", "kurum_turu")}
                          for h in r["hits"]["hits"][:3]]}
    else:
        ozet = {b["key"]: {"5xx": b["doc_count"], "kurum": {k["key"]: k["doc_count"] for k in b["kurum"]["buckets"]}}
                for b in r["aggregations"]["yollar"]["buckets"]}
    MD += [f"## Sorgu: {ad}", "", s["aciklama"] + ".", "", "İstek:", "", "```json",
           json.dumps({"index": I, **s["govde"]}, ensure_ascii=False, indent=1), "```", "", "Yanıt özeti:", "", "```json",
           json.dumps(ozet, ensure_ascii=False, indent=1), "```", "",
           f"Gecikme ({a.tekrar} çağrı): istemci p50 **{sonuc['istemci_p50']} ms** · p99 **{sonuc['istemci_p99']} ms** · "
           f"en çok {sonuc['istemci_max']} ms · ES took p50 {sonuc['took_p50']} ms · p99 {sonuc['took_p99']} ms. "
           f"Kartın sınırı p99 ≤ 200 ms.", ""]

if a.kaydet:
    with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows(OLC)
    print(f"✓ {len(OLC)} ölçüm kanit/olcumler.csv'ye eklendi")
if a.md:
    open(f"/kit/{a.md}", "w", encoding="utf-8").write("\n".join(MD) + "\n")
    print(f"✓ {a.md}")

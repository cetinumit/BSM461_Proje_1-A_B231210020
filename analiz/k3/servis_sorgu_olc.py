"""Önceden doldurulmuş Elasticsearch indekslerinde salt okunur sorgu ölçümü."""

import argparse
import json
import math
import statistics
import time
import urllib.parse
import urllib.request


def request(base, path, body=None):
    content = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(base + path, data=content,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as response:
        return json.load(response)


def workloads(experiment, start, end):
    filters = [{"term": {"deney": experiment}},
               {"range": {"pencere_baslangic": {"gte": start, "lt": end}}}]
    return {
        "saatlik_trafik": ("toplu-ozet-saatlik", {
            "size": 24, "sort": [{"saat_tr": "asc"}],
            "_source": ["saat_tr", "istek"],
        }),
        "5xx_yol": ("toplu-ozet-5xx-yol", {
            "size": 10, "sort": [{"hata_5xx": "desc"}, {"yol_kalibi": "asc"}],
            "_source": ["yol_kalibi", "hata_5xx"],
        }),
        "son_5xx_penceresi": ("akis-5xx", {
            "size": 1, "query": {"bool": {"filter": filters}},
            "sort": [{"pencere_baslangic": "desc"}],
            "_source": ["pencere_baslangic", "pencere_bitis", "oran_5xx", "uyari", "esik"],
        }),
        "son_yavas_yol": ("akis-yavas-yol", {
            "size": 1, "query": {"bool": {"filter": filters}},
            "sort": [{"pencere_baslangic": "desc"}],
            "_source": ["pencere_baslangic", "pencere_bitis", "yol_kalibi", "ort_sure_ms"],
        }),
    }


def measure(base, index, body, warmup, count):
    path = f"/{index}/_search?" + urllib.parse.urlencode({"request_cache": "false"})
    index_count = request(base, f"/{index}/_count")["count"]
    matched = request(base, f"/{index}/_count", {"query": body.get("query", {"match_all": {}})})["count"]
    if not matched:
        raise ValueError("İndekste bu filtreye uyan belge yok.")
    for _ in range(warmup):
        request(base, path, body)
    timings, failures = [], []
    for _ in range(count):
        start = time.perf_counter_ns()
        try:
            result = request(base, path, body)
            elapsed = (time.perf_counter_ns() - start) / 1e6
            if result.get("timed_out") or result["_shards"]["failed"] or not result["hits"]["hits"]:
                raise ValueError("Zaman aşımı, shard hatası veya boş yanıt.")
            timings.append(elapsed)
        except (OSError, ValueError) as exc:
            failures.append(str(exc))
    out = {"indeks_belge": index_count, "filtreye_uyan": matched, "isinma": warmup,
           "deneme": count, "basarili": len(timings), "hata": len(failures)}
    if failures:
        out["ilk_hata"] = failures[0]
    if timings:
        timings.sort()
        out["p50_ms"] = round(statistics.median(timings), 3)
        for q in (95, 99):
            out[f"p{q}_ms"] = round(timings[math.ceil(len(timings) * q / 100) - 1], 3)
        out["p99_hedefi"] = ("saglandi" if out["p99_ms"] <= 200 else "asilmis") if not failures else "hatalarla_olculdu"
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:9200")
    parser.add_argument("--deney", required=True)
    parser.add_argument("--baslangic", required=True, help="UTC ISO-8601, dahil")
    parser.add_argument("--bitis", required=True, help="UTC ISO-8601, hariç")
    parser.add_argument("--isinma", type=int, default=10)
    parser.add_argument("--tekrar", type=int, default=1000)
    parser.add_argument("--kosul", required=True, help="Makine, eşzamanlı yazma ve koşu kimliği")
    args = parser.parse_args()
    if args.tekrar <= 0 or args.isinma < 0:
        parser.error("Tekrar pozitif, ısınma negatif olmayan bir sayı olmalı.")
    base = args.url.rstrip("/")
    try:
        version = request(base, "/")["version"]["number"]
    except (OSError, ValueError, KeyError) as exc:
        parser.exit(1, f"Elasticsearch erişilemedi: {exc}\n")
    incomplete = False
    for name, (index, body) in workloads(args.deney, args.baslangic, args.bitis).items():
        try:
            result = measure(base, index, body, args.isinma, args.tekrar)
        except (OSError, ValueError) as exc:
            result = {"durum": "ölçülmedi", "neden": str(exc)}
        incomplete |= "p99_ms" not in result or bool(result.get("hata"))
        print(json.dumps({"sorgu": name, "indeks": index, "kosul": args.kosul,
                          "es_surumu": version, "istek": body, **result}, ensure_ascii=False))
    return int(incomplete)


if __name__ == "__main__":
    raise SystemExit(main())

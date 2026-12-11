# Elasticsearch sorguları (Z9) — indeks `web-loglari` (199,223 belge)

Komut: `docker compose exec araclar python is/es_sorgu_olcum.py --tekrar 100 --kaydet --md kanit/es-sorgular.md`
Ölçüm zamanı (UTC): 2026-12-11 12:08 · ES 8.15.3, tek düğüm, 1 parça, 0 replika · request_cache=false · ilk 5 çağrı ısınma.

> Not: bu ölçüm sırasında aynı bilgisayarda bir akış deneyi (r1, Spark) çalışıyordu. p50 ile p99 arasındaki fark (≈ 4 → ≈ 100 ms) 100 çağrının birkaçındaki yavaş yanıtlardan geliyor; p99 ≈ en çok.

## Eşleme (mapping)

`is/es_mapping.json` — `dynamic: strict` (beklenmeyen alan reddedilir).

```json
{
 "dynamic": "strict",
 "properties": {
  "ajan": {
   "type": "text",
   "fields": {
    "ham": {
     "type": "keyword"
    }
   },
   "analyzer": "standard"
  },
  "bayt": {
   "type": "long"
  },
  "bot": {
   "type": "boolean"
  },
  "durum": {
   "type": "short"
  },
  "durum_sinifi": {
   "type": "keyword"
  },
  "ip_maskeli": {
   "type": "keyword"
  },
  "kurum_turu": {
   "type": "keyword"
  },
  "olay_zamani": {
   "type": "date"
  },
  "sure_ms": {
   "type": "float"
  },
  "ulke": {
   "type": "keyword"
  },
  "yol": {
   "type": "keyword"
  },
  "yol_kalibi": {
   "type": "keyword"
  },
  "yontem": {
   "type": "keyword"
  }
 }
}
```

## Sorgu: arama

Verideki son 1 saatte /odeme yolunda 5xx dönen istekler (en yeni 10 belge).

İstek:

```json
{
 "index": "web-loglari",
 "size": 10,
 "sort": [
  {
   "olay_zamani": "desc"
  }
 ],
 "track_total_hits": true,
 "query": {
  "bool": {
   "filter": [
    {
     "term": {
      "yol_kalibi": "/odeme"
     }
    },
    {
     "range": {
      "durum": {
       "gte": 500
      }
     }
    },
    {
     "range": {
      "olay_zamani": {
       "gte": "2026-12-10T23:59:58.274Z||-1h",
       "lte": "2026-12-10T23:59:58.274Z"
      }
     }
    }
   ]
  }
 }
}
```

Yanıt özeti:

```json
{
 "toplam_eslesen": 5,
 "ilk_3": [
  {
   "olay_zamani": "2026-12-10T23:53:25.367Z",
   "ip_maskeli": "10.203.206.0",
   "yol": "/odeme",
   "durum": 503,
   "sure_ms": 274.1,
   "kurum_turu": "mobil"
  },
  {
   "olay_zamani": "2026-12-10T23:49:37.509Z",
   "ip_maskeli": "10.211.176.0",
   "yol": "/odeme",
   "durum": 503,
   "sure_ms": 9.4,
   "kurum_turu": "mobil"
  },
  {
   "olay_zamani": "2026-12-10T23:30:42.325Z",
   "ip_maskeli": "10.124.113.0",
   "yol": "/odeme",
   "durum": 500,
   "sure_ms": 83.3,
   "kurum_turu": "veri-merkezi"
  }
 ]
}
```

Gecikme (100 çağrı): istemci p50 **8.46 ms** · p99 **115.99 ms** · en çok 116.53 ms · ES took p50 4.0 ms · p99 112 ms. Kartın sınırı p99 ≤ 200 ms.

## Sorgu: toplama

Yol kalıbı başına 5xx sayısı (terms) ve her yolda kurum türü kırılımı (Toplu 2 sorusunun ES karşılığı).

İstek:

```json
{
 "index": "web-loglari",
 "size": 0,
 "query": {
  "range": {
   "durum": {
    "gte": 500
   }
  }
 },
 "aggs": {
  "yollar": {
   "terms": {
    "field": "yol_kalibi",
    "size": 5
   },
   "aggs": {
    "kurum": {
     "terms": {
      "field": "kurum_turu",
      "size": 4
     }
    }
   }
  }
 }
}
```

Yanıt özeti:

```json
{
 "/urun/{n}": {
  "5xx": 5086,
  "kurum": {
   "veri-merkezi": 2576,
   "ev": 1442,
   "mobil": 566,
   "kurumsal": 502
  }
 },
 "/static/logo.png": {
  "5xx": 716,
  "kurum": {
   "veri-merkezi": 363,
   "ev": 203,
   "mobil": 80,
   "kurumsal": 70
  }
 },
 "/kampanya": {
  "5xx": 702,
  "kurum": {
   "veri-merkezi": 361,
   "ev": 192,
   "mobil": 87,
   "kurumsal": 62
  }
 },
 "/hesabim": {
  "5xx": 698,
  "kurum": {
   "veri-merkezi": 384,
   "ev": 184,
   "mobil": 86,
   "kurumsal": 44
  }
 },
 "/static/app.js": {
  "5xx": 681,
  "kurum": {
   "veri-merkezi": 339,
   "ev": 210,
   "kurumsal": 71,
   "mobil": 61
  }
 }
}
```

Gecikme (100 çağrı): istemci p50 **6.93 ms** · p99 **93.26 ms** · en çok 98.63 ms · ES took p50 4.0 ms · p99 90 ms. Kartın sınırı p99 ≤ 200 ms.


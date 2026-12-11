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


## Toplu sonuçlar Elasticsearch'te (G17)

Komut: `docker compose exec araclar python is/es_toplu_yukle.py --kaydet --md kanit/es-sorgular.md` · ölçüm zamanı (UTC) 2026-12-11 15:46

K1'in toplu hat sonuçları (`analiz/sonuc_*.csv`) dört indekse açık eşlemeyle (`dynamic: strict`) yüklendi; `_id` = tablonun anahtar sütunları (yeniden yüklemede aynı belgeler).

| İndeks | CSV satırı = belge |
|---|---|
| `toplu-ozet-saatlik` | 24 |
| `toplu-ozet-5xx-yol` | 13 |
| `toplu-ozet-5xx-kurum` | 4 |
| `toplu-ozet-gun-saat` | 336 |

Sorgu — her günün en yüksek 5xx oranlı saati (Toplu 1 bulgusunun servis deposundan okunması):

```json
{
 "size": 0,
 "aggs": {
  "gun": {
   "terms": {
    "field": "gun_tr",
    "size": 31,
    "order": {
     "_key": "asc"
    }
   },
   "aggs": {
    "tepe": {
     "top_hits": {
      "size": 1,
      "sort": [
       {
        "oran_5xx_yuzde": "desc"
       }
      ],
      "_source": [
       "saat_tr",
       "oran_5xx_yuzde",
       "istek"
      ]
     }
    }
   }
  }
 }
}
```

Gecikme (100 çağrı, request_cache=false, 5 ısınma): istemci p50 **5.6 ms** · p99 **10.16 ms** · en çok 13.5 ms · ES took p50 3.0 ms · p99 6 ms. Kartın sınırı p99 ≤ 200 ms.

Yanıt özeti (gün → en yüksek saat, TR saati):

| Gün | Saat (TR) | 5xx oranı % | İstek |
|---|---|---|---|
| 2026-11-27 | 5 | 31.433 | 1368 |
| 2026-11-28 | 19 | 30.602 | 12862 |
| 2026-11-29 | 13 | 30.746 | 11917 |
| 2026-11-30 | 5 | 33.333 | 1338 |
| 2026-12-01 | 14 | 30.833 | 10424 |
| 2026-12-02 | 5 | 31.843 | 1297 |
| 2026-12-03 | 3 | 28.719 | 1358 |
| 2026-12-04 | 11 | 30.137 | 10293 |
| 2026-12-05 | 21 | 30.539 | 16949 |
| 2026-12-06 | 6 | 29.73 | 2627 |
| 2026-12-07 | 8 | 29.892 | 6363 |
| 2026-12-08 | 22 | 30.136 | 17295 |
| 2026-12-09 | 8 | 29.572 | 6425 |
| 2026-12-10 | 8 | 30.165 | 6544 |
| 2026-12-11 | 0 | 6.114 | 7933 |

Not: Tablo Türkiye saatiyle; 14 UTC günü 15 TR gününe yayılıyor: 2026-11-27 21 saat (03–23), 2026-12-11 3 saat (00–02), arası 24'er saat. 12-11'in 3 saatinde patlama yok (en yüksek %6,114). Diğer günlerin her birinde en yüksek saat %28,719–33,333 aralığında ve saat günden güne değişiyor (rapor 7.2 ile aynı).

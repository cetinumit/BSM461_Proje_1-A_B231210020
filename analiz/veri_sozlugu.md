# Veri sözlüğü — Şablon 1 (web sunucu logları)

Grup kodu **B231210020** · üretici: `araclar/uretici.py --sablon log` · Kafka konusu `web-loglari` (anahtar: `ip`, 3 bölüm) ·
toplu ham veri `s3://ham/log/tarih=YYYY-AA-GG/*.jsonl` (satır başına bir JSON olay).

Bu belgedeki bütün sayılar şu veriden ve komutlardan geldi (ölçümler `kanit/olcumler.csv`'de):

| Veri | Üretim komutu | Hacim |
|---|---|---|
| Toplu | `docker compose exec araclar python araclar/uretici.py --grup B231210020 --sablon log --toplu 200000 --gun 2` | 2 gün (2026-12-09, 2026-12-10), 2 dosya, 200.000 satır |
| Akış | `uretici.py --grup B231210020 --sablon log --hiz 5 --sure 10` ve ardından `--hiz 50 --sure 20` | 1.050 olay gönderildi, Kafka'da 1.054 mesaj |
| Boyut tablosu | toplu üretimle birlikte yazılır: `s3://ham/boyut/log/ip_bilgisi.csv` | 2.000 satır |

Yeniden üretmek için: `analiz/alan_profili.py` (alan profili) ve `analiz/kusur_ornekleri.py` (dört kusur).

## 1. Olay alanları

| Alan | Tip (JSON) | Anlamı | Değer kümesi / aralık (200.000 satırlık toplu veride) | Örnek | KVKK |
|---|---|---|---|---|---|
| `olay_zamani` | string, ISO-8601 UTC, ms (`…Z`) | İsteğin sunucuya geldiği an (olay zamanı; Kafka'ya yazılma anı değil) | 2026-12-09T00:00:01.091Z … 2026-12-10T23:59:58.274Z | `2026-12-11T10:17:53.695Z` | — |
| `ip` | string (IPv4) | İsteği yapan istemcinin IP adresi; Kafka mesaj anahtarı ve `ip_bilgisi.csv` ile join anahtarı | 2.000 farklı adres (10.x.x.x) | `10.148.249.104` | ⚠️ **Kişisel veri** |
| `yontem` | string | HTTP yöntemi | `GET` 179.977 · `POST` 19.976 | `GET` | — |
| `yol` | string | İstenen URL yolu; `/urun/{n}` ve `/api/stok/{n}` n=1…500 | 1.012 farklı değer (13 kalıp) | `/api/arama` | — |
| `durum` | integer | HTTP durum kodu | 200: 159.865 · 404: 11.594 · 304: 11.516 · 500: 9.638 · 301: 3.766 · 503: 3.571 | `200` | — |
| `bayt` | integer | Yanıt boyutu (bayt) | en az 15 · medyan 2.988 · p99 48.196 · en çok 446.659 | `528` | — |
| `sure_ms` | float (1 ondalık) | Yanıt süresi (ms) | en az 1,0 · medyan 39,7 · p99 484,2 · en çok 7.987,4 | `41.2` | — |
| `ajan` | string | İstemci yazılımı (User-Agent) | 6 değer, her biri ≈ %16,6; botlar (`Googlebot/2.1`, `curl/8.4`) 66.518 satır, %33,26 | `Mozilla/5.0 (iPhone)` | ⚠️ ip ile birlikte iz sürmeye yardım eder |

Ortalama olay boyutu (JSON satırı, UTF-8): **179,0 bayt** (toplu, 200.000 satır) · **178,8 bayt** (akış örneği, 50 mesaj).

## 2. Boyut tablosu: `ip_bilgisi.csv`

| Alan | Tip | Anlamı | Değer kümesi (2.000 satır) |
|---|---|---|---|
| `ip` | string | Join anahtarı (olaydaki `ip`) | 2.000 farklı adres |
| `ulke` | string | IP'nin ülkesi | TR 1.844 · NL 62 · US 50 · DE 44 |
| `kurum_turu` | string | Ağın türü | ev 1.104 · mobil 499 · kurumsal 382 · veri-merkezi 15 |

## 3. Dört bilinçli kusur — verimizden gerçek örnekler

Komut: `docker compose exec araclar python analiz/kusur_ornekleri.py` (`--kaydet` ile sayımlar `kanit/olcumler.csv`'ye eklenir).

### 3.1 Çarpık anahtar (toplu veri)
2.000 farklı IP var. En sık IP tek başına olayların **%17,39**'unu, en sık 10 IP **%46,43**'ünü üretiyor. İlk 5'in hepsi `ip_bilgisi.csv`'de `veri-merkezi`:

| IP | Olay | Pay | Ülke | Kurum |
|---|---|---|---|---|
| 10.124.113.62 | 34.772 | %17,39 | NL | veri-merkezi |
| 10.127.73.59 | 16.236 | %8,12 | NL | veri-merkezi |
| 10.19.44.112 | 10.180 | %5,09 | TR | veri-merkezi |
| 10.136.1.251 | 7.504 | %3,75 | TR | veri-merkezi |
| 10.111.13.131 | 5.922 | %2,96 | DE | veri-merkezi |

Akışta da aynı durum görülüyor: anahtar `ip` olduğu için 3 bölüme dağılım dengesiz (1.054 mesaj: bölüm 0 → 431, bölüm 1 → 256, bölüm 2 → 367). En sık anahtarın payı %17,17. → Bölüm anahtarı seçimi (Z2/Z8) bunu hesaba katmalı.

### 3.2 Geç olay (yalnızca akış)
Geç olay, Kafka mesaj zaman damgası (üreticinin gönderdiği an) ile `olay_zamani` arasındaki fark **≥ 30 sn** olan olay demek. Üretici geç olayları 30 sn ile senaryodaki üst sınır arasında geriye atar. 1.054 mesajda **14 geç olay** var (**%1,33**; senaryo kartı: %1, en fazla 2 dk). En büyük gecikme **1,98 dk**. Zamanında gelen olaylarda fark 0,00 sn. Örnek (bölüm 0, offset 331, 119 sn geç):
```json
{"olay_zamani": "2026-12-11T10:17:27.325Z", "ip": "10.124.113.62", "yontem": "GET", "yol": "/urun/469", "durum": 200, "bayt": 1721, "sure_ms": 22.3, "ajan": "curl/8.4"}
```

### 3.3 Tekrar eden olay
- Toplu: 200.000 satırda birebir aynı satırların fazlası **402 satır** (%0,201). Üretici de "içinde 402 tekrar" yazdı. Örnek (2 kez):
  `{"olay_zamani": "2026-12-09T05:28:03.382Z", "ip": "10.212.44.166", "yontem": "GET", "yol": "/urun/380", "durum": 200, "bayt": 3203, "sure_ms": 15.8, "ajan": "Mozilla/5.0 (Android 14)"}`
- Akış: üretici 1.050 olay gönderdi ("gönderilen" sayısına tekrarlar dahil değil), Kafka'da 1.054 mesaj var. Fark **4 birebir tekrar**. Örnek: `{"olay_zamani": "2026-12-11T10:19:13.236Z", "ip": "10.54.154.18", "yol": "/api/arama", "durum": 404, …}` 2 kez.
- ⚠️ Dikkat: üretici rastgeleliği grup kodundan tohumlar. Aynı komut iki kez çalışınca **aynı olay dizisi yeni zaman damgalarıyla** tekrar gönderilir (ör. `10.107.165.14 /hesabim 200 28326 57.0 ajan=null` hem 10:18:01.700'de hem 10:19:11.231'de var). Bunlar birebir tekrar değildir, `olay_zamani` farklıdır. Tekilleştirme (dedup) anahtarı tasarlanırken buna dikkat edilmeli.

### 3.4 Kirli kayıt (eksik alan ya da null)
Toplu veride **375 satır** (%0,188): 193 satırda bir alan hiç yok, 182 satırda bir alan `null`. Alanlara göre: yol 66 · ip 60 · ajan 55 · bayt 53 · durum 50 · yontem 47 · sure_ms 44. `olay_zamani` hiç bozulmuyor. Akışta 1.054 mesajın 5'i kirli.
- Eksik alan örneği (`yol` yok): `{"olay_zamani": "2026-12-09T12:26:23.059Z", "ip": "10.95.73.84", "yontem": "GET", "durum": 200, "bayt": 1308, "sure_ms": 36.0, "ajan": "Mozilla/5.0 (Macintosh)"}`
- Null örneği (`ajan` null): `{"olay_zamani": "2026-12-09T16:28:09.453Z", "ip": "10.207.40.199", "yontem": "GET", "yol": "/urun/342", "durum": 404, "bayt": 28326, "sure_ms": 43.9, "ajan": null}`

Ne yapılacağı (at / düzelt / ayrı tabloya ayır) bir ekip kararı (yol haritası Adım 8.5, K1). Bu belge yalnızca kusurları gösteriyor.

## 4. KVKK notu

- `ip` KVKK'ya göre **kişisel veridir**. Belirli ya da belirlenebilir bir kişiyle ilişkilendirilebilir (özellikle `ev` ve `mobil` aboneler). Bu veri setindeki adresler sahte (10.0.0.0/8 özel aralık), ama gerçek sistemde maskeleme (son okteti sıfırlama), anahtarlı karma (HMAC) ya da saklama süresini kısaltma düşünülmeli. Senaryo kartında ham verinin saklama süresi 365 gün.
- `ajan` tek başına kişiyi tanımlamaz, ama `ip` + `ajan` + `olay_zamani` birleşimi kullanıcıyı izlemeye yarayabilir.
- `ip_bilgisi.csv`'deki `ulke` / `kurum_turu` toplulaştırılmış bilgidir. Kişisel veri sayılmaz ama `ip` ile birleşince profili zenginleştirir.

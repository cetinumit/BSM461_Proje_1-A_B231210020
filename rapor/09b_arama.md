# 9b. Arama ve pano: Elasticsearch + Kibana (Z9)

> Taslak (K2). Servis deposu seçimi (Z6, 9a) K3'te. Buradaki p99 ölçümleri onun girdisi.
> Sayılar `kanit/olcumler.csv`'den (`z9_*`). Ayrıntı ve tam istek/yanıtlar: `kanit/es-sorgular.md`.
> Komutlar: `is/es_yukle.py`, `is/es_sorgu_olcum.py`, `is/kibana_pano.py`. Eşleme: `is/es_mapping.json`.

## 9b.1 Ne yükledik?

Toplu verinin tamamı (S3 `ham/log/`, 200.000 satır) aynı temizlikten geçirildi:
- Kirli 375 satır atıldı `[z9_es_kirli_atilan]`.
- 8 alana göre 402 tekrar atıldı `[z9_es_tekrar_atilan]`.
- `ip_bilgisi.csv` ile birleştirildi (kurum türü, ülke).
- IP'nin son okteti maskelendi.
- **199.223 belge** yüklendi `[z9_es_yuklenen_belge]`, 16,5 sn'de `[z9_es_bulk_suresi]` (12.106 belge/s `[z9_es_bulk_hizi]`).
- İndeks 29,7 MB `[z9_es_indeks_boyutu]`.

Belge kimliği (`_id`), 8 alanın SHA-1'i. Yükleme iki kez çalışırsa aynı belgelerin üstüne yazar, çift belge oluşmaz.

Akış sonuçları ayrı iki indekse yazılıyor: `akis-5xx` (Akış 1) ve `akis-yavas-yol` (Akış 2). `akis_log.py --es` ile, `_id = deney|pencere_baslangic`. Yeniden işlenen bir yığın aynı belgeyi günceller.

## 9b.2 Eşleme (mapping) kararları

**Tablo 9b.1 — `web-loglari` eşlemesi**

| Alan | Tür | Neden |
|---|---|---|
| `olay_zamani` | `date` | Zaman aralığı süzgeci ve zaman histogramı (pano) |
| `ip_maskeli` | `keyword` | **KVKK:** ham IP ES'ye hiç girmiyor, son oktet `0` (ör. `10.124.113.0`). Tam eşleşme ve sayma yeterli. Metin analizi gereksiz |
| `yontem`, `yol`, `durum_sinifi`, `kurum_turu`, `ulke` | `keyword` | Hepsi tam eşleşme / terms toplama. `text` olsaydı `/urun/123` parçalara ayrılır, toplanamazdı |
| `yol_kalibi` | `keyword` | `/urun/{n}`: Akış 2 ile aynı kalıp. Ürün kimliği başına binlerce kova yerine sayfa türü |
| `durum` | `short` | Aralık sorgusu (`≥ 500`). 3 haneli sayı için en küçük tür |
| `bayt` (`long`), `sure_ms` (`float`) | sayı | Ortalama / yüzdelik toplamaları |
| `ajan` | `text` (standard analizör) + `ajan.ham` `keyword` | "bot", "curl" gibi sözcüklerle arama için `text`. Tarayıcı dağılımı için `keyword` alt alan |
| `bot` | `boolean` | `ajan`'dan türetildi. Bot trafiği süzgeci |

- **`dynamic: strict`.** Beklenmeyen bir alan gelirse belge reddedilir. Varsayılan dinamik eşleme her metin alanını `text` + `keyword` olarak iki kez dizinler. Üreticinin kirli kayıtlarında bir alanın türü değişirse (sayı yerine metin) eşleme sessizce bozulur.
- **Analizör.** Türkçe analizör gerekmiyor, çünkü log şablonunda doğal dil yok: alanlar yol, kod, tarayıcı dizgesi. `ajan` için `standard` yeterli. Türkçe analizör şablon 4 için.
- **Kit ayarı:** 1 parça (shard), 0 replika. 30 MB'lık indeks için tek parça yeterli, tek düğümde replika atanamaz. Üretimde 3 düğüm, 1 replika (bkz. 6.3).

## 9b.3 İki sorgu ve gecikme

Her sorgu 100 kez çalıştırıldı (`request_cache=false`, önce 5 ısınma çağrısı). İstemci süresi Python `perf_counter` ile, ES süresi yanıttaki `took` ile ölçüldü.

**Tablo 9b.2 — Sorgu gecikmesi (100 çağrı)**

| Sorgu | Ne | p50 (istemci) | p99 (istemci) | ES `took` p50 / p99 |
|---|---|---|---|---|
| **Arama** | Verinin son 1 saatinde `yol = /odeme` ve `durum ≥ 500` (bool + filter, en yeni 10 belge) | 8,46 ms `[z9_es_arama_istemci_p50]` | 115,99 ms `[z9_es_arama_istemci_p99]` | 4,0 / 112 ms |
| **Toplama** | 5xx'ler `yol_kalibi`'na göre terms (ilk 10) + her yolda `kurum_turu` alt toplaması | 6,93 ms `[z9_es_toplama_istemci_p50]` | 93,26 ms `[z9_es_toplama_istemci_p99]` | 4,0 / 90 ms |

- İkisi de kartın sınırının (**p99 ≤ 200 ms**) altında.
- **Uyarı:** Ölçüm sırasında aynı bilgisayarda bir Spark akış işi çalışıyordu. p99 ≈ en çok, yani birkaç yavaş çağrıdan geliyor. Medyan 4 ms. Kuyruk ES'nin kendisinden değil makinenin paylaşılmasından kaynaklanıyor olabilir. Bunu ayrıca ölçmedik.
- **Sonuçlar:**
  - Toplama sorgusu Toplu 2 sorusunun ES karşılığı. En çok 5xx `/urun/{n}`'de (5.086 `[z9_es_toplama_ilk_yol_5xx]`), ardından `/static/logo.png` (716 `[z9_es_toplama_logo_5xx]`; toplu hattaki tekilleştirmeli sayımla aynı, bkz. Tablo 6.4). Her yolda 5xx'lerin yaklaşık yarısı `veri-merkezi` IP'lerinden (`/urun/{n}`: 2.576 / 5.086 `[z9_es_toplama_ilk_yol_veri_merkezi]`).
  - Arama son 1 saatte 5 eşleşme buldu `[z9_es_arama_eslesen]`.

## 9b.4 Pano (Kibana)

`bsm461-pano` (`http://localhost:5601/app/dashboards#/view/bsm461-pano`), üç görsel:

1. **İstek sayısı — zaman ve durum sınıfı** (`web-loglari`, saatlik yığılmış sütun). Gündüz/gece döngüsü ve 5xx patlaması görünüyor.
2. **5xx sayısı — yol kalıbı** (ilk 10, yatay sütun).
3. **Akış — 5 dk pencerede 5xx oranı ve eşik** (`akis-5xx`). Akış işi `--es` ile çalışırken her yığında (30 sn) güncellenir.

- **Verisini nereden alıyor:** Görsel 1–2 toplu yükleme, görsel 3 akış işinin ES'ye yazdığı pencereler.
- **Ne sıklıkla güncelleniyor:** Panonun otomatik yenilemesi 30 sn (kayıtlı panoda açık). Akış verisi 30 sn'lik tetikle ve pencere kapandıktan ~180 sn sonra geliyor (bkz. 8.7).

![Şekil 9b.1](../kanit/kibana-pano.png)

**Şekil 9b.1 — Kibana panosu `bsm461-pano` (son 3 gün).** Üstte saatlik istek sayısı durum sınıfına göre: iki günün gündüz/gece döngüsü ve 5xx'in (mavi) arttığı saatler görünüyor. Altta solda 5xx'lerin yol kalıbına göre dağılımı (`/urun/{n}` açık ara önde), sağda akış paneli.

![Şekil 9b.2](../kanit/kibana-pano-akis.png)

**Şekil 9b.2 — Akış paneli, es1 koşusu (eşik 0,20, yatay çizgi).** 5 dk'lık kayan pencerelerin 5xx oranı akış işinden Elasticsearch'e yazıldı. 12:06 UTC penceresi (eksende Türkiye saatiyle 15:06) 0,2456 ile eşiği geçti ve `uyari=true` yazıldı. Bu, üretici başlarken oluşan 281 olaylık bir kenar pencere (bkz. 8.1).

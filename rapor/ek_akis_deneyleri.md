# Ek A — Akış hattı ve arama (Elasticsearch) ayrıntısı (8. ve 9b bölümleri için)

> 8. bölümden taşınan ayrıntılar: ölçüm adları (köşeli parantez = `kanit/olcumler.csv`'deki satır), tam tablolar ve deney zaman çizelgeleri. Ham kanıtlar: `kanit/watermark-deneyi.md`, `kanit/yeniden-baslatma-deneyi.md`, `kanit/kirilma-deneyi-kafka.md`, `kanit/uyari-gosterimi.md`.
>
> **Koşu adları** (kanıt dosyalarının adları): **g10** ilk akış koşusu (kart koşulu, 12 dk) · **g12** Kafka durdurma deneyi ·
> **w-kart / w-gec30 / w-gec30-10dk** geç veri (watermark) deneyi koşuları · **r1 / r2** yeniden başlatma deneyleri
> (`kill -9` yığınlar arasında / yığın ortasında) · **es1** sonuçları Elasticsearch'e de yazan koşu ·
> **uyari-demo / uyari-demo2** düşük eşikli uyarı gösterimi (0,10 / 0,05).

## A.1 Eşik ve canlı uyarı (8.1'e)

**Eşik 0,20.** Toplu verideki 2.874 adet 5 dk pencerede 5xx oranı:
- p50 0,0574 `[z8_esik_5xx_p50]`
- p95 0,1045 `[z8_esik_5xx_p95]`
- p99 0,7596 `[z8_esik_5xx_p99]`

**p99 eşik olamaz.** Eşik hesabında kullandığımız iki günde (12-09, 12-10) patlama 05:00–05:20 UTC'deydi; 14 günlük veride patlama her gün bir saat sürüyor ama saati değişiyor (7.2). Bu iki günde büyük patlama pencerelerin %1'inden fazlasını kaplıyor, bu yüzden p99 patlamanın **içine** düşüyor. p99'u eşik almak, patlamanın büyük kısmında uyarı vermemek demek. 0,20 ≈ 2 × p95: bu eşiği aşan 51 pencerenin 48'i büyük patlama `[z8_esik_asan_pencere]`. Kalan 3'ü 12-09 gecesi düşük hacimli (52–59 olay) tek bir dönem. Bu yüzden gerçek sistemde uyarıya "pencerede en az N olay" koşulu eklenmeli.

**Uyarı canlı akışta da çalıştı (es1, gerçek eşik 0,20).**
- 12:06–12:11 penceresi: 281 olay `[z8_es1_uyari_penceresi_olay]`, oran 0,2456 `[z8_es1_uyari_penceresi_oran]`. Kafka'nın tamamından hesaplanan oran da aynı, yani yanlış uyarı değil `[z8_es1_yanlis_uyari]`.
- Ama bu, üretici yeni başlarken oluşan düşük hacimli bir kenar pencere. Yukarıdaki "en az N olay" ihtiyacını canlı akışta da gösteriyor.
- Patlamanın saati günden güne değiştiği için (7.2) onu önceden bilip canlı akışa denk getiremiyoruz. Gerçek eşiğin büyük patlamada çalıştığını canlı göstermek bu yüzden mümkün olmadı. Uyarı yolunun çalıştığını gösteren düşük eşikli koşu `kanit/uyari-gosterimi.md`'de, **gösterim amaçlı** ve buradaki sonuçlarla karıştırılmamalı.

r2 koşusunda da (gerçek eşik 0,20) 12:16–12:21 penceresi 2 olayla (oran 0,5) uyarı verdi `[z8_r2_uyari_penceresi_olay]`. Kafka'dan beklenen oran da aynı.

**Akış 2'nin cevabı (`analiz/akis_yavas_yol_say.py`, akış işinin S3'e yazdığı `yavas_yol` çıktısı, 10 koşu):**
- Yazılan pencere 19 `[z8_akis_yavas_yol_pencere]`. Dolu pencere, yani kazanan yolda en az 30 olay olan pencere: 15 `[z8_akis_yavas_yol_dolu_pencere]`. Bunlarda kazanan yolun en az 44 olayı var `[z8_akis_yavas_yol_dolu_olay_min]`.
- Dolu pencerelerin hepsinde en yavaş yol `/sepet`: 15 `[z8_akis_yavas_yol_sepet_pencere]`. Ortalaması 199,2 `[z8_akis_yavas_yol_sepet_ort_min]` ile 250,2 ms `[z8_akis_yavas_yol_sepet_ort_max]` arasında.
- Kenar pencere 4 `[z8_akis_yavas_yol_kenar_pencere]`. Kazanan yolda en çok 24 olay var `[z8_akis_yavas_yol_kenar_olay_max]`. Bunlar es1 12:05 (`/api/arama`, 2 olay), g12 11:10 (`/api/stok/{n}`, 1 olay), w-gec30-10dk 11:25 (`/sepet`, 1 olay) ve 11:30 (`/api/arama`, 24 olay; geç verinin atıldığı koşu).
- Toplu sağlama (toplu hat, `analiz/yavas_yol.py`): `/sepet` 229,5 ms `[z8_yavas_yol_1_ort_sure]`, yolların ortancası 49,1 ms `[z8_yavas_yol_ortanca]`. 4.032 pencerenin %95,1'inde `/sepet` en yavaş `[z8_yavas_yol_1_pencere_payi]`.

## A.2 Üretici ayarları (8.3'e)

- **Ne sağlıyor:**
  - `acks=all`: lider, mesajı bütün eşzamanlı kopyalar (ISR) yazmadan onaylamaz.
  - `enable.idempotence=true`: yeniden denenen bir mesaj bölümde ikinci kez yazılmaz ve bölüm içi sıra korunur.
- **Bedeli:**
  - Üretimde her yazmada en yavaş ISR kopyasını beklemek.
  - Bu kitte ölçülebilir bir bedel yok: tek bölümde acks=all medyan 132.918,8 kayıt/s `[z8_kapasite_uretici_acks_all]`, acks=1 + idempotent kapalı 120.772,9 kayıt/s `[z8_kapasite_uretici_acks_1]`. Fark koşular arası oynamanın içinde. RF 1'de ISR tek kopya.
- **Senaryomuz için doğru mu? Evet.**
  - Kafka durdurma deneyinde (g12, Kafka 61 sn kapalı) üretici 7 bağlantı hatası verdi ama hiçbir mesajı kaybetmedi. Kafka dönünce kuyruğu gönderdi ve hiçbiri çift yazılmadı. Kafka'daki fazla mesaj (57) tam olarak üreticinin bilerek gönderdiği tekrar sayısı `[z8_g12_kafka_tekrar]`.
  - Kartın kayıp sınırı %1 ve uyarının doğruluğu, birkaç ms'lik gecikmeden önemli.

## A.3 Watermark deneyi (8.4'e)

- **Kart:** olayların %1'i en fazla 2 dk geç gelir. Sayıma girmeyen en fazla %1. Uyarı en geç 600 sn.
- **Kart koşulunda (w-kart, 30.000 olay):**
  - Geç gelen 273 olay `[z8_w-kart_kafka_gec_30sn]`.
  - 2 dk'dan geç olay 0, watermark'ın attığı 0, kaçan 0 `[z8_w-kart_sabit_pencere_kacan]`.
  - En kötü olay→cevap 480 sn `[z8_w-kart_gecikme_baslangic_max]` (600 sn'nin altında).
- **Geç veri deneyi.** Ayrıntılar `kanit/watermark-deneyi.md`'de.

**Tablo A.1 — Geç veri oranı ve watermark kaybı (her koşu 30.000 olay, watermark 2 dk)**

| Koşu | Geç oranı / en çok gecikme | >2 dk geç gelen | Spark'ın attığı | Kaçan (yazılan pencerelerde) | En kötü olay→cevap |
|---|---|---|---|---|---|
| w-kart | %1 / 2 dk (kart) | 0 | 0 | 0 (%0) | 480 sn |
| w-gec30 | %30 / 2 dk | 0 | 0 | 0 (%0) | 480 sn |
| w-gec30-10dk | %30 / 10 dk | 7.410 | 6.161 | 6.056 (%29,98) | 900 sn |

Kaynak: `[z8_<koşu>_kafka_gec_120sn_ustu]`, `[z8_<koşu>_spark_watermark_dusen_dedup]`, `[z8_<koşu>_sabit_pencere_kacan]`, `[z8_<koşu>_sabit_pencere_kacan_oran]`, `[z8_<koşu>_gecikme_baslangic_max]`.

- **Kaybı belirleyen oran değil gecikme.** %30 geç veri, gecikme watermark'ın içinde kaldıkça kayıpsız.
- **10 dk gecikmede iki hedef çelişiyor.**
  - Watermark 2 dk kalırsa kayıp %30 olur. Kayıp, 5xx oranını pencere başına 0,0418'e kadar kaydırdı `[z8_w-gec30-10dk_oran_max_fark]`.
  - Watermark 10 dk'ya çıkarılırsa olay→cevap ≈ 960 sn olur (hesap, ölçülmedi). Bu, 600 sn sınırının üstünde.
- Kartın dışındaki bu durumda gecikmeden yana seçtik: geç gelen uyarı işe yaramaz. Atılan geç olaylar toplu hatta sayılır.

## A.4 Teslim garantisi (8.5'e)

| Halka | Mekanizma | Garanti |
|---|---|---|
| Üretici → Kafka | `acks=all` + idempotent üretici | Bölüm içinde yeniden denemede çift yazmaz (idempotent üretici). Üreticinin **bilerek** gönderdiği tekrarlar ayrı olaylardır. |
| Kafka → Spark | Ofsetler checkpoint'te (`s3a://islenmis/_checkpoint/log/<deney>/`). Yeniden başlayınca son tamamlanmamış yığın aynı ofset aralığıyla yeniden işlenir | En az bir kez okuma |
| Spark → S3 Parquet (`hata_orani`, `kirli`) | Dosya hedefinin commit günlüğü `_spark_metadata`: bir yığının dosyaları ancak günlüğe yazılınca görünür. Yeniden işlenen yığın ikinci kez eklenmez | Tam bir kez, okuyucu `_spark_metadata`'yı kullanırsa (r1, r2, g12 ile gösterildi) |
| Spark → S3 `yavas_yol` (foreachBatch) | Her yığın `batch_id=N` klasörüne `overwrite`. Yeniden işlenince aynı klasörün üstüne yazılır | Tam bir kez (idempotent yazma; r1, r2, g12'de sabit pencerelerde kaçan 0, fazla 0) |
| Spark → Elasticsearch | `_id = deney\|pencere_baslangic` ile `_bulk index`, S3'ten ayrı bir sorgu ve ayrı checkpoint | Idempotent yazma (aynı `_id` aynı belgenin üstüne yazar), **deneyle doğrulanmadı**: yeniden başlatma deneyleri `--es` olmadan yapıldı |
| Mantıksal tekrarlar | `dropDuplicatesWithinWatermark(8 alan)` | Watermark içinde gelen tekrar 1 kez sayılır |

**Deneyle gösterdiklerimiz:**
- **Kafka 61 sn durdu, iş çöktü ve yeniden başlatıldı (g12):** kayan pencerelerde beklenen 81.987 ↔ sayılan 81.987, en büyük fark 0 `[z8_g12_kayan_pencere_max_fark]`. Sabit pencerelerde kaçan 0 `[z8_g12_sabit_pencere_kacan]`.
- **İş `kill -9` ile öldürüldü ve aynı checkpoint ile yeniden başlatıldı, yığınlar arasında (r1) ve yığın ortasında (r2):** kayıp 0, çift sayım 0, S3'te kayıtsız dosya 0. Bkz. A.5.

**Ortak cümlemiz:** S3'teki pencere sonuçlarında tam bir kez gösterdik (yeniden başlatma deneyleri r1, r2 ve Kafka durdurma deneyi); Elasticsearch dahil bütün hat için bu iddiayı kurmuyoruz — ES ile S3 ortak commit kullanmıyor.

Spark yığınları yeniden **işliyor** (okuma en az bir kez), ama S3'e sonucu ikinci kez **yazmıyor**. ES'ye yazma ile S3'e yazma ayrı sorgularda, ayrı checkpoint'lerle yürüyor. Biri yazıp öteki yazmadan iş ölürse iki depo bir süre farklı olabilir. Bu yüzden iddiayı S3 ile sınırlıyoruz.

**Sınırları:**
- `_spark_metadata`'yı okumayan bir okuyucu (ör. S3 klasörünü doğrudan okuyan DuckDB) yarım kalmış bir yığının dosyalarını görebilir.
- Tekilleştirme 8 alana dayanıyor. Aynı ms'de aynı içerikli iki gerçek istek tek sayılır (6.5).

## A.5 Yeniden başlatma deneyleri (8.6'ya)

Ayrıntı: `kanit/yeniden-baslatma-deneyi.md`.

**Tablo A.2 — Yeniden başlatma: önce / sonra**

| | r1: `kill -9`, yığınlar arası | r2: `kill -9`, yığın ortasında | g12: Kafka kesintisi, yığın ortasında hata |
|---|---|---|---|
| Ölmeden önce tamamlanan son yığın | batch 8 `[z8_r1_son_yigin_oncesi]` | batch 9; batch 10 yarımda `[z8_r2_yarim_yigin]` | `hata_orani`, `kirli`: batch 5 (batch 6 yarım kaldı); `yavas_yol`: batch 6 |
| İşin ölü kaldığı süre | 62 sn `[z8_r1_olu_sure]` | 63 sn `[z8_r2_olu_sure]` | 131 sn `[z11_spark_elle_yeniden_baslatma_gecikmesi]` |
| Yeniden başlayınca ilk yığın | batch 9: 5.310 satır, 20.343 ms `[z8_r1_ilk_yigin_satir]` | batch 10 yeniden, 1.504 satır `[z8_r2_yarim_yigin_yeniden_satir]`; sonra 6.009 satır `[z8_r2_birikmis_yigin_satir]` | `hata_orani`, `kirli`: batch 6 yeniden, aynı 1.503 satır; `yavas_yol` batch 7'den devam. Ardından birikmiş yığın 11.976 satır `[z11_birikmis_yigin_satir]` |
| Kayan pencereler: beklenen ↔ sayılan | 89.727 ↔ 89.727, fark 0 `[z8_r1_kayan_pencere_max_fark]` | fark 0 `[z8_r2_kayan_pencere_max_fark]` | 81.987 ↔ 81.987, fark 0 |
| Sabit pencerelerde kaçan | 0 `[z8_r1_sabit_pencere_kacan]` | 0 `[z8_r2_sabit_pencere_kacan]` | 0 |
| S3'te `_spark_metadata`'ya kayıtsız (yetim) dosya | 0 / 30 (`hata_orani`), 0 / 63 (`kirli`) `[z8_r1_hata_orani_kayitsiz_dosya]` | 0 / 31, 0 / 60 `[z8_r2_hata_orani_kayitsiz_dosya]` | ölçülmedi |
| En kötü olay→cevap | 555,4 sn `[z8_r1_gecikme_baslangic_max]` | 570 sn `[z8_r2_gecikme_baslangic_max]` | 690 sn |

Yeniden başlayan iş:
- Checkpoint'teki son commit edilmiş yığından sonrasını okuyor, bu yüzden **kayıp yok**.
- Commit edilmemiş yığını aynı ofset aralığıyla yeniden işliyor. Yazma idempotent/atomik olduğu için **çift sayım yok** (A.4).
- Ölü kalınan süre gecikmeye ekleniyor. Biriken olaylar tek bir büyük yığında işleniyor (r1'de normalin ≈ 3,5 katı, r2'de ≈ 4 katı).
- **İş kendiliğinden yeniden başlamıyor.** İki deneyde de yeniden başlatmayı biz yaptık. Gerçek sistemde bir denetleyici (Kubernetes `restartPolicy`, YARN yeniden deneme) gerekir.

## A.6 Gecikme (8.7'ye)

| Koşu | Pencere bitişinden yazılmaya: en az / medyan / en çok | En kötü olay→cevap |
|---|---|---|
| g10 (kart koşulu, 36.000 olay, 12 dk) | 180 / 180 / 180 sn | 480 sn `[z8_g10_gecikme_baslangic_max]` |
| g12 (Kafka 61 sn durdu, iş çöktü) | 180 / 180 / 390 sn | 690 sn `[z8_g12_gecikme_baslangic_max]` ❌ |
| w-gec30-10dk (10 dk geç veri) | 180 / 180 / 600 sn | 900 sn ❌ |

180 sn = watermark 120 sn + tetik/yığın süresi. Yığın süresi medyan ≈ 10 sn (`kanit/akis-ilerleme-*.jsonl`).

## A.7 Elasticsearch ve Kibana ayrıntısı (9b'ye)

### A.7.1 Yükleme

Toplu verinin tamamı (S3 `ham/log/`, 200.000 satır) aynı temizlikten geçirildi:
- Kirli 375 satır atıldı `[z9_es_kirli_atilan]`.
- 8 alana göre 402 tekrar atıldı `[z9_es_tekrar_atilan]`.
- `ip_bilgisi.csv` ile birleştirildi (kurum türü, ülke).
- IP'nin son okteti maskelendi.
- **199.223 belge** yüklendi `[z9_es_yuklenen_belge]`, 16,5 sn'de `[z9_es_bulk_suresi]` (12.106 belge/s `[z9_es_bulk_hizi]`).
- İndeks 29,7 MB `[z9_es_indeks_boyutu]`.

Belge kimliği (`_id`), 8 alanın SHA-1'i. Yükleme iki kez çalışırsa aynı belgelerin üstüne yazar, çift belge oluşmaz.

Akış sonuçları ayrı iki indekse yazılıyor: `akis-5xx` (Akış 1) ve `akis-yavas-yol` (Akış 2). `akis_log.py --es` ile, `_id = deney|pencere_baslangic`. Yeniden işlenen bir yığın aynı belgeyi günceller.

### A.7.2 Eşleme

**Tablo A.3 — `web-loglari` eşlemesi**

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

### A.7.3 Sorgular

Her sorgu 100 kez çalıştırıldı (`request_cache=false`, önce 5 ısınma çağrısı). İstemci süresi Python `perf_counter` ile, ES süresi yanıttaki `took` ile ölçüldü.

**Tablo A.4 — Sorgu gecikmesi (100 çağrı)**

| Sorgu | Ne | p50 (istemci) | p99 (istemci) | ES `took` p50 / p99 |
|---|---|---|---|---|
| **Arama** | Verinin son 1 saatinde `yol = /odeme` ve `durum ≥ 500` (bool + filter, en yeni 10 belge) | 8,46 ms `[z9_es_arama_istemci_p50]` | 115,99 ms `[z9_es_arama_istemci_p99]` | 4,0 / 112 ms |
| **Toplama** | 5xx'ler `yol_kalibi`'na göre terms (ilk 10) + her yolda `kurum_turu` alt toplaması | 6,93 ms `[z9_es_toplama_istemci_p50]` | 93,26 ms `[z9_es_toplama_istemci_p99]` | 4,0 / 90 ms |

- İkisi de kartın sınırının (**p99 ≤ 200 ms**) altında.
- **Uyarı:** Ölçüm sırasında aynı bilgisayarda bir Spark akış işi çalışıyordu. p99 ≈ en çok, yani birkaç yavaş çağrıdan geliyor. Medyan 4 ms. Kuyruk ES'nin kendisinden değil makinenin paylaşılmasından kaynaklanıyor olabilir. Bunu ayrıca ölçmedik.
- **Sonuçlar:**
  - Toplama sorgusu Toplu 2 sorusunun ES karşılığı. En çok 5xx `/urun/{n}`'de (5.086 `[z9_es_toplama_ilk_yol_5xx]`), ardından `/static/logo.png` (716 `[z9_es_toplama_logo_5xx]`; toplu hattaki tekilleştirmeli sayımla aynı, bkz. Tablo 6.4). Her yolda 5xx'lerin yaklaşık yarısı `veri-merkezi` IP'lerinden (`/urun/{n}`: 2.576 / 5.086 `[z9_es_toplama_ilk_yol_veri_merkezi]`).
  - Arama son 1 saatte 5 eşleşme buldu `[z9_es_arama_eslesen]`.

### A.7.4 Pano

`bsm461-pano` (`http://localhost:5601/app/dashboards#/view/bsm461-pano`), üç görsel:

1. **İstek sayısı — zaman ve durum sınıfı** (`web-loglari`, saatlik yığılmış sütun). Gündüz/gece döngüsü ve 5xx patlaması görünüyor.
2. **5xx sayısı — yol kalıbı** (ilk 10, yatay sütun).
3. **Akış — 5 dk pencerede 5xx oranı ve eşik** (`akis-5xx`). Akış işi `--es` ile çalışırken her yığında (30 sn) güncellenir.

- **Verisini nereden alıyor:** Görsel 1–2 toplu yükleme, görsel 3 akış işinin ES'ye yazdığı pencereler.
- **Ne sıklıkla güncelleniyor:** Panonun otomatik yenilemesi 30 sn (kayıtlı panoda açık). Akış verisi 30 sn'lik tetikle ve pencere kapandıktan ~180 sn sonra geliyor (bkz. 8.7).

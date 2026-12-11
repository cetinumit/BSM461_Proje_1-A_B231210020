# Z6 — Servis Deposu

BSM461 · B231210020 · Şablon 1 · Web sunucu log analizi

## 1. Amaç ve kapsam

Servis deposu, geçmiş trafik ve hata özetlerini ve yakın zamanda kesinleşen akış pencerelerini operasyon ekibine sorgulanabilir biçimde sunar. Bu çalışma erişim desenlerini tanımlar, Elasticsearch ile MongoDB’yi karşılaştırır ve mevcut K2 entegrasyonuna uygun belge, dağıtım ve ölçüm kararlarını gerekçelendirir. Proje-Odevi.pdf’deki Adım 9 (s. 13) ve Z6 (s. 19), erişim sıklığı ve gecikme hedefi, sonuç yazımı, belge modeli ve shard anahtarı riskini kapsar. Ekip yol haritasına göre bu kararlar K3’e, Elasticsearch ve Kibana entegrasyonu K2’ye aittir. Şablon 1’in Elasticsearch gereksinimi yönergenin s. 6–7, 15 ve 19’unda yer alır.

Sayısal deney sonuçlarının kaynağı `kanit/olcumler.csv` dosyasıdır. Kod ve kanıt belgeleri ölçüm koşullarını ve uygulanan yolları açıklar. Senaryo kartı **servis sorgusu p99 ≤ 200 ms** ve **akış cevabı en geç 600 sn** olmak üzere farklı iki süre hedefi tanımlar. Yeni şema, sıklık ve üretim kararları öneri olarak gösterilmiştir. [Senaryo kartı](../../kanit/senaryo.txt) · [Ölçüm CSV’si](../../kanit/olcumler.csv) · [Z1 ölçek analizi](z1_olcek.md) · [Z10 veri kalitesi](z10_veri_kalitesi.md)

## 2. Servis deposunun mimarideki yeri

| Bileşen | Projedeki görev |
|---|---|
| SeaweedFS | S3 arayüzüyle ham JSONL, boyut dosyası, işlenmiş tablolar, akış çıktıları ve checkpoint için nesne deposu. |
| Kafka | Olayları bölümlü günlükte sıraya alır. Spark olayları ofsetlerden okur ve yeniden işleyebilir. |
| Spark | Toplu temizleme, JOIN ve özetleme ile akışın olay zamanı, watermark, 5xx uyarısı ve yavaş yol seçimini hesaplar. |
| Delta Lake | SeaweedFS üzerinde toplu tabloların sürümlü ve işlemsel gösterimi. Analitik geçmişi ve yeniden hesaplamayı destekler. |
| Elasticsearch ve Kibana | Elasticsearch belgeleri indeksleyerek zaman aralığı, filtre, toplama ve ayrıntı sorgularını sunar. Kibana, ES veri görünümleri üzerinden pano oluşturur. Sorgu sırasında yeniden Spark işi başlatma ihtiyacını azaltır. |

**Mevcut entegrasyon.** K2’nin `is/es_yukle.py` işi, SeaweedFS’in `ham/log/` altındaki olayları Python’da okuyup zorunlu alan kontrolü, tekilleştirme, IP boyut tablosuyla zenginleştirme ve IP maskelemesi sonrasında `web-loglari` indeksine yazar. Bu bir geçmiş olay indeksidir. `is/toplu_is.py` artık temizleme, karantina, dedup, tarih bölümlü Zstd Parquet, dört toplu CSV ve Delta özet tablosu üretir. G17 ile `is/es_toplu_yukle.py` dört Spark sonuç CSV’sini `toplu-ozet-*` indekslerine yükler; Delta doğrudan okunmaz. Mevcut Kibana betiği zaman/durum sayımı ve 5xx yol dağılımını `web-loglari` üzerinden oluşturuyor. [README](../../README.md) · [Compose](../../docker-compose.yml) · [Toplu iş](../../is/toplu_is.py) · [ES yükleyici](../../is/es_yukle.py) · [Kibana panosu](../../is/kibana_pano.py)

Akışta `--es` ile çalışan `is/akis_log.py`, kapanan kayan pencerenin 5xx özetini `akis-5xx`, sabit pencerenin en yavaş yol kalıbını `akis-yavas-yol` indeksine gönderir. S3 kipinde ilk çıktı için Parquet yazıcısı ve ayrı bir ES sorgusu vardır. En yavaş yol yazıcısı S3 ve ES yazımını aynı `foreachBatch` çalıştırmasında yapar. Bütün yolları içeren `yol_ortalama` Parquet’te kalır. Kibana’nın `akis-yavas-yol` veri görünümü var, bu görünüm için panoda ayrı panel tanımlı görünmüyor. ES1 kanıtı `--es` yazım yoluyla ilişkili Spark sonuçlarını gösterir. ES1’de `akis-5xx` indeksi 4 belge ve S3 hata oranı çıktısı 4 satır içeriyor (`z9_es_akis_5xx_belge`, `z9_s3_akis_5xx_satir`); sayı eşitliği içerik eşitliği, yeniden oynatma veya görünürlük gecikmesi kanıtı değildir. [Akış işi](../../is/akis_log.py) · [ES1 ilerleme günlüğü](../../kanit/akis-ilerleme-es1.jsonl) · [ES1 özeti](../../kanit/akis-ozet-es1.txt)

**Toplu özet entegrasyonu (G17).** K1’in dört sonuç CSV’si ayrı indekslerde sorgulanabilir. Mevcut yükleyici indeksleri silip tekrar oluşturur; sürüm ve tarih kapsamı için ek meta veri ve güvenli alias yayını üretim önerisidir. Özet indeksleri pano sorgularını destekler, mevcut maskeli olay indeksi ayrıntı incelemesinde kullanılabilir. Spark/Delta ve akış Parquet’i kaynak sonuç olarak, Elasticsearch bunlardan yeniden oluşturulabilen sorgu katmanı olarak ele alınır.

## 3. Erişim deseni tablosu

Tablodaki sıklıklar sorgu yükü için **tasarım önerisidir**. K2’nin mevcut Kibana betiği, aktif pano için **30 sn** otomatik yenileme ayarı içerir. Bu değer bir yapılandırmadır. Oturum sayısı ve kullanıcı kaynaklı istek hızı bekleyen ölçümlerdir. Ölçülen p99 sütununda varsa doğrudan eşleşen uygulama sorgusu veya kapsamı belirtilmiş Z9 referansı gösterilir. [Pano ayarı](../../is/kibana_pano.py) · [Senaryo kartı](../../kanit/senaryo.txt)

| Sorgu adı | Sorgunun amacı | Kullanılan veri | Filtreleme ve toplulaştırma türü | Sorgu sıklığı | Beklenen yanıt süresi | Ölçülen p99 | Ölçüm kaynağı | Durum |
|---|---|---|---|---|---|---|---|---|
| Saatlik trafik (Toplu 1) | Saatlere göre istek yoğunluğunu ve isteğe bağlı durum sınıfı dağılımını göstermek | `web-loglari`, `toplu-ozet-saatlik`, `toplu-ozet-gun-saat` | Zaman aralığı, yerel saat dilimi ve durum sınıfı. Olay belgesinde `date_histogram + count`, özette `sum(istek)` | Pano açılışı, toplu sonuç yayımlandığında veya tarih filtresi değiştiğinde | p99 ≤ 200 ms | Bekleyen ölçüm | CSV’de saatlik trafik p99 kaydı bulunamadı | Pano zaman grafiği ve ES saatlik/gün-saat özetleri var; saatlik sorgunun ayrı testi bekliyor. |
| En çok 5xx üreten yollar (Toplu 2) | Hata sayısı en yüksek yol kalıplarını ve gerekiyorsa kurum kırılımını göstermek | `web-loglari`, `toplu-ozet-5xx-yol` | Zaman aralığı ve 5xx koşulu. Mevcut olaylarda `terms(yol_kalibi)` ve kurum kırılımı, özette yol bazında `sum(hata_5xx)` ve azalan sıralama | Pano açılışı, tarih veya kurum filtresi değiştiğinde | p99 ≤ 200 ms | **93,26 ms**, mevcut tüm indeks üzerinde Z9 yol ve kurum toplaması | `z9_es_toplama_istemci_p99` | Mevcut sorgu hedef içinde. Zaman filtreli ve Spark özetli sürümün p99’u bekliyor. |
| Son kapanan 5xx uyarı pencereleri (Akış 1) | Son kesinleşmiş pencerenin hata oranını ve uyarı durumunu görüntülemek | `akis-5xx` | `deney` ve `pencere_baslangic` aralığı. En yeni pencereyi seçme, gerekirse `uyari = true` filtresi | Aktif panoda 30 sn yenileme ve isteğe bağlı uyarı incelemesi | p99 ≤ 200 ms | Bekleyen ölçüm | CSV’de bu ES sorgusunun p99 kaydı bulunamadı | ES yazıcı ve pano grafiği var. Sorgu gecikmesi bekliyor. |
| Pencerenin en yavaş yolu (Akış 2) | Kapanan sabit pencerede ortalama süresi en yüksek yol kalıbını göstermek | `akis-yavas-yol` | `deney` ve istenen pencere. Kazanan belgeyi doğrudan oku veya pencere başlangıcına göre en yeniyi seç | Pano veya operasyon ekranı açılışında ve pencere değişiminde | p99 ≤ 200 ms | Bekleyen ölçüm | CSV’de bu ES sorgusunun p99 kaydı bulunamadı | ES yazıcı ve veri görünümü var. Ayrı panel ve sorgu testi bekliyor. |

**Ek erişim deseni (G17):** Her günün en yüksek 5xx oranlı saati, `toplu-ozet-gun-saat` üzerinde gün bazında `terms` + `top_hits` ile okunur. Pano/rapor açılışı veya analiz isteğinde çalışması önerilir; p99 hedefi 200 ms, ölçüm 10,16 ms (`z9_es_toplu_patlama_istemci_p99`). Bu, saatlik trafik sorgusunun ayrı ölçümü değildir.

`akis-5xx` belgeleri örtüşen kayan pencerelerdir. Panoda oran ve uyarı pencere düzeyinde okunmalı. Bu belgelerin olay sayılarını toplayarak bir dönemin tekil trafiği hesaplanmaz. [Akış işi](../../is/akis_log.py)

## 4. Elasticsearch ve MongoDB karşılaştırması

| Ölçüt | Elasticsearch | MongoDB |
|---|---|---|
| Veri modeli | Eşlemeli JSON belgeleri. `keyword`, `date`, sayısal alan ve analiz edilen `text` alanları amaca göre tanımlanabilir. | BSON belgeleri, gömülü alanlar veya ayrı koleksiyon referansları. Erişim desenine göre şema ve doğrulama tanımlanabilir. |
| Anahtar bazlı erişim | İndeks ve deterministik `_id` ile belge okunabilir. | `_id` sorgusu ve uygun bileşik indekslerle belge veya uygulama anahtarı erişimi. |
| Zaman aralığı | `date` aralık filtresi ve takvim aralıklarına göre `date_histogram`. | Tarih alanına uygun indeksle aralık sorgusu, gerekirse aggregation ile zaman kovası. |
| Filtreleme | Tam değer için `term`, aralık için `range`, birleştirmek için `bool.filter`. | Eşitlik ve aralık operatörleri, sorgu biçimine göre tekil veya bileşik indeks. |
| Toplulaştırma | Tarih, terim ve metrik aggregations. Zaman/yol/durum kırılımları Kibana’da doğrudan kullanılabilir. | `$match`, `$group` ve `$sort` gibi adımlarla aggregation pipeline. Gerektiğinde sonuçlar ayrı özette tutulabilir. |
| Metin arama | Ters indeks ve analizörlerle kelime bazlı arama. K2, `ajan` için `standard` analizörü ve kesin eşleşme için `ajan.ham` kullanıyor. | MongoDB 7.0, metin indeksleri ve `$text` sunar. Bu proje değerlendirmesi, Compose’daki MongoDB servisini esas alır. |
| İndeksleme maliyeti | Alan indeksleri, doc values, refresh, segment birleştirme ve replikalar CPU, disk ve yazım kapasitesi tüketir. | İkincil indeks sayısı ve metin indeksleri yazma ve depolama maliyetini artırır. Maliyet seçilen sorgu indekslerine bağlıdır. |
| Yatay ölçeklenebilirlik | İndeksin primary shard’ları veri ve iş yükünü dağıtır. Replica kopyaları dayanıklılık ve okuma kapasitesini destekler. | Koleksiyonlar seçilen shard anahtarı üzerinden range veya hash ile dağıtılabilir. Hedefli sorgu davranışı shard anahtarına bağlıdır. |
| Güncelleme | Aynı somut indeks ve `_id` ile `index` eylemi belgeyi yeniler. Arama görünürlüğü refresh zamanına bağlıdır. | `updateOne`, alan güncellemeleri ve upsert ile belge tabanlı işlem. Tek belge yazımları atomiktir. |
| Kibana | K2’nin mevcut veri görünümleri Elasticsearch alanlarını doğrudan sorgular. | Mevcut Kibana veri görünümlerini kullanmak için MongoDB çıktısının ES’ye aktarılması gerekir. |
| Projeye uygunluk | Zaman aralığı, yol/durum filtresi, toplama ve pano için ortak bir sorgu yüzeyi sağlar. | İş yükü çoğunlukla sabit kimlikle belge okuma, sık kısmi güncelleme ve uygulama kaydı yönetimine dönüşürse güçlü adaydır. |

[Varlık eşlemesi](../../is/es_mapping.json) · [Elastic 8.15 Bulk](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/docs-bulk.html) · [Elastic 8.15 arama görünürlüğü](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/near-real-time.html) · [MongoDB 7.0 shard düzeni](https://www.mongodb.com/docs/v7.0/sharding/) · [MongoDB 7.0 metin indeksi](https://www.mongodb.com/docs/v7.0/core/indexes/index-types/index-text/) · [MongoDB 7.0 yazma atomikliği](https://www.mongodb.com/docs/v7.0/core/write-operations-atomicity/)

## 5. Servis deposu seçimi ve gerekçesi

**Seçim Elasticsearch.** Projenin başlıca okuma işlemleri zaman aralığı içinde 5xx ve yol filtresi, saatlik sayım, yol sıralama ve kesinleşmiş pencere özetlerini okumadır. K2’nin `date`, `keyword` ve sayısal alan eşlemesi sorgularla uyumlu. Kibana aynı görünümlerden okur ve ayrıntı araması, özet tablolarla aynı servis üzerinden sunulabilir. Bu seçim Şablon 1 isterini de karşılar. Kayıtlı Z9 ölçümleri seçimi laboratuvar koşullarında destekler. Erişim tablosundaki diğer sorguların ve üretim yükünün doğrulanması bekliyor.

MongoDB, önceden hesaplanmış küçük özetlerin baskın kullanımı kimlik bazlı okuma ve alan bazlı sık güncelleme olduğunda uygun bir alternatif. Böyle bir tasarımda zaman aralığı için bileşik indeks ve gerekirse ayrı pano aktarımı gerekir. İki servis arasında aynı veri, sorgu ve yükle karşılaştırmalı ölçüm bulunmadığı için hız üstünlüğü sonucuna varılamaz. [Ölçüm CSV’si](../../kanit/olcumler.csv) · [ES sorgu kanıtı](../../kanit/es-sorgular.md)

## 6. Veri modeli ve belge şemaları

K2’nin `is/es_mapping.json` dosyası üç mevcut indekste `dynamic: strict` kullanır. Akış belge türlerinde aşağıdaki alanlar ve türler güncel eşlemeden alındı. G17 toplu özet mapping’i `is/es_toplu_yukle.py` içindedir; dört indeks strict mapping, 1 primary/0 replica ile oluşturulur. Mevcut olay seviyesindeki `web-loglari` mapping’i bu iki yeni belge türünü kendiliğinden kabul etmez. [Mevcut mapping](../../is/es_mapping.json) · [Toplu iş](../../is/toplu_is.py) · [Akış işi](../../is/akis_log.py)

| Belge türü ve durum | Alanlar ve veri tipleri | Gömme, referans ve zaman | Deterministik kimlik ve indeksleme |
|---|---|---|---|
| Saatlik trafik · **Mevcut** `toplu-ozet-saatlik` / `toplu-ozet-gun-saat` | `saat_tr: byte`, `istek: long`, `hata_5xx: long`, `oran_5xx_yuzde: float`; gün-saat indeksinde ayrıca `gun_tr: date` (`yyyy-MM-dd`). | Gömülü sayaç; saat özeti tüm dönemi, gün-saat özeti yerel tarihi kapsar. | `_id`: saat veya gün ve saat, ayraç ile birleştirilir. Kapsam/sürüm alanı eklenmesi önerilir; oranları toplamak yerine sayaçlardan hesapla. |
| 5xx yol/kurum özeti · **Mevcut** `toplu-ozet-5xx-yol` / `toplu-ozet-5xx-kurum` | `yol_kalibi` veya `kurum_turu: keyword`, `istek: long`, `hata_5xx: long`, `oran_5xx_yuzde: float`. | Gömülü dönem sayaçları; gün-yol ve yol-kurum birleşik kırılımı bu özetlerde yoktur. | `_id`: yol kalıbı veya kurum türü; zaman filtreli yol için ayrı yeni özet gerekir. |
| 5xx uyarı penceresi · **Mevcut `akis-5xx`** | `pencere_baslangic`, `pencere_bitis`, `yazilma_zamani: date`. `olay_sayisi`, `hata_5xx: long`. `oran_5xx`, `esik: float`. `uyari: boolean` ve `deney: keyword`. | Kayan pencerenin tüm metrikleri tek belgede. Pano zamanı `pencere_baslangic`. Parquet’teki `son_kafka_zamani` ES yazıcısında çıkarılır. | Mevcut `_id = deney + pencere_baslangic`. Kayan pencere kapandığında `_bulk index` işlemi yazar. Aynı deney ve başlangıç yeniden işlendiğinde aynı somut indeksteki belge yenilenir. |
| Ortalama süresi en yüksek yol · **Mevcut `akis-yavas-yol`** | `pencere_baslangic`, `pencere_bitis`, `yazilma_zamani: date`. `yol_kalibi`, `deney: keyword`. `olay_sayisi: long`. `ort_sure_ms`, `p95_sure_ms: float`. | Sabit pencerenin kazanan yol kalıbı ve sayaçları aynı belgede. Pano zamanı `pencere_baslangic`. Parquet `batch_id` alanı ES’ye gönderilmez. | Mevcut `_id = deney + pencere_baslangic`. Kazanan yol kimliğe katılmaz ve pencere yeniden değerlendirilirse önceki kazananın yerini alabilir. Bir pencerenin bütün yolları gerekirse ilgili `yol_ortalama` çıktısı kullanılır. |

Özetler okuma için gerekli sayaçları gömer. Akışta deney alanı tutulur; toplu özetlerde veri kümesi ve kaynak sürümü alanları henüz yoktur, eklenmeleri önerilir. Bu bilgiler Spark ve Delta çıktısını bulmak için kullanılır, servis sorgusu sırasında satır düzeyinde JOIN gerektirmez. Akış 5xx oranı bir orandır, sunumda yüzdeye çevrilebilir. Yavaş yol belgesindeki `p95_sure_ms` web isteklerinin yanıt süresidir ve ES sorgusunun p95’i olarak yorumlanmaz.

**IP minimizasyonu.** K2 `web-loglari` yüklemesinde ham IP ile boyut eşleşmesi yapıyor, son okteti sıfırlanmış `ip_maskeli` alanını ve `ajan` bilgisini indeksliyor. Ham IP belge gövdesine eklenmiyor, ancak mevcut `_id` ham alan değerleri de dahil edilerek SHA-1 ile üretiliyor. Maskeleme ve anahtarsız özet, tek başına anonimleştirme güvencesi olarak değerlendirilemez. Mevcut akış özetlerinde IP alanı yok. Önerilen toplu özetlerde `ip`, `ip_maskeli`, IP takma adı ve ham `ajan` gerekmiyor. Kurum kırılımı ancak analiz için gerekli olduğunda eklenmelidir. [ES yükleyici](../../is/es_yukle.py) · [Mevcut mapping](../../is/es_mapping.json) · [Z10 IP politikası](z10_veri_kalitesi.md)

## 7. Shard ve routing tasarımı

**Elasticsearch.** Varsayılan `_routing`, `_id` değeridir ve belge ilgili indeksin primary shard’larına hash tabanlı yönlendirilir. Artan zaman damgası içeren bir `_id`, bu varsayılan dağıtımla tek başına sıcak shard oluşturmaz. Risk, özel `routing` değerinin tarih, sıcak IP veya yüksek trafikli yol gibi az sayıda yaygın değere bağlanmasıyla yoğunlaşır. Aynı değeri taşıyan belgeler aynı hedefe yöneltilir. Zaman bazlı indekslemede yeni yazımlar etkin zaman indeksine yoğunlaşabilir, ancak bu indeks içinde varsayılan hash dağıtımı sürer. Bir indeksin tek primary shard’ı varsa ilgili indeksin trafiğini o shard taşır. [Elastic 8.15 routing](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/mapping-routing-field.html)

**Proje kararı.** IP veya gün üzerinden özel routing kullanmadan başlayıp zaman ve `deney` filtrelerini kullanmak uygundur. Toplu ham veride en sık IP’nin **%17,39** payı, IP’ye dayalı routing’in dengesizlik riskini gösterir (`toplu_en_cok_ip_payi`). Özet belgelere IP taşınmayacağından Kafka’daki sıcak anahtar, ES shard anahtarı olarak devralınmaz. Zaman serisi büyürse kısa ömürlü sıcak indeks ve tarih aralığıyla seçilen tarihsel indeksler değerlendirilebilir. Aynı pencerenin düzeltmeleri için olay zamanından belirlenen aynı somut indeks kullanılmalı. Rollover alias’ı başka bir somut indekse geçmişse eski `_id` yeni indekste ikinci belge oluşturabilir. Birden çok shard’a yayılmış yol sıralamasında `terms` kovalarının doğruluğu incelenmeli. Kesin ilk N gerekiyorsa bütün yol özetleri taranabilir veya sıralama Spark’ta hazırlanabilir. [Ölçüm CSV’si](../../kanit/olcumler.csv) · [Elastic 8.15 terms aggregation](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/search-aggregations-bucket-terms-aggregation.html)

**MongoDB.** Shard anahtarı koleksiyonun alanlarından seçilir. Artan `olay_zamani` üzerinde range sharding, yeni yazımları en yeni aralığa ve o aralığı taşıyan shard’a yığabilir. Takvim aralığı sorguları için hedefleme avantajı vardır. Yüksek kardinaliteli mantıksal kimliğin hash’i yazıları dengeli dağıtma adayıdır. Zaman filtresi bu anahtarı içermiyorsa sorgu birden fazla shard’a yayılabilir. Özet koleksiyonunda kimlik bazlı okuma baskınsa hash, zaman aralığı baskınsa zaman bileşeni içeren anahtar erişim örüntüsüne göre ölçülmelidir. [MongoDB 7.0 sharding](https://www.mongodb.com/docs/v7.0/sharding/) · [MongoDB 7.0 monoton anahtar](https://www.mongodb.com/docs/v7.0/core/sharding-troubleshooting-shard-keys/)

## 8. Tekilleştirme ve güncelleme davranışı

K2’nin geçmiş olay yükleyicisi eksik/null alan içeren olayları ayırıp sekiz alan üzerinden SHA-1 ile aynı olayları eliyor. `z9_es_kirli_atilan` **375 satır**, `z9_es_tekrar_atilan` **402 satır**. Bu sayılar K2 yükleyicisinin kapsamındadır. K1’in ayrı 3 milyonluk Spark deneyinde 6.027 kirli, 5.922 geçerli tekrar ve 2.988.051 temiz tekil satır kaydedilmiştir (`z10_kirli_satir`, `z10_tekrar_satir`, `z10_temiz_satir`). Mevcut yükleyici çalıştırıldığında var olan indeksleri silip yeniden kurar. `--yalniz-indeks` da aynı başlangıç yolundan geçer. Canlı indeksi devreden çıkarmadan yenilemek için öneri, yeni sürüm indeksine yükleme, kaynak özetlerle sayım karşılaştırması ve okuma alias’ını doğrulamadan sonra değiştirmektir. [Ölçüm CSV’si](../../kanit/olcumler.csv) · [ES yükleyici](../../is/es_yukle.py)

Akışta sabit deney ve pencere kimliği, aynı somut indekse yeniden gönderilen bir belgenin sayısını artırmaz. `batch_id` ve yazım zamanı kimliğin parçası olmamalı. Yeniden hesaplamada eski değer daha yeni düzeltmenin üstüne yazılabiliyorsa sürüm kontrolü veya tek yazıcı politikası gerekir. ES ile Parquet birlikte atomik commit yapmıyor. Bulk çağrısı kısmen başarılı olabilir ve ES’deki indeks silinirse Spark checkpoint’inde tamamlanmış görünen pencereler otomatik olarak yeniden yazılmayabilir. Yeniden oynatma deneyi, aynı pencere kimliğini koruma, kısmi hatayı tekrar deneme ve kaynak/indeks uzlaştırmasını birlikte kapsamalı. Mevcut yeniden başlatma kanıtı S3 çıktılarını ölçüyor. ES hedefinde yeniden deneme sonrası belge sayısı ve içerik eşleşmesi bekleyen ölçümdür. [Akış işi](../../is/akis_log.py) · [Yeniden başlatma deneyi](../../kanit/yeniden-baslatma-deneyi.md) · [Elastic 8.15 Bulk](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/docs-bulk.html)

## 9. Performans ölçümleri ve p99 doğrulama yöntemi

**Mevcut ölçüm ortamı.** Bu deney 200.000 ham kayıtlı önceki koşuya aittir; 3 milyonluk veri kümesinin ham olayları ES'de ölçülmedi; G17 bu kümenin küçültülmüş sonuçlarını ayrı olarak ölçtü.  `web-loglari` indeksi **199.223 belge** (`z9_es_yuklenen_belge`) ve **29,7 MB primary store** (`z9_es_indeks_boyutu`) ile sınandı. Ölçüm betiği her sorguda **100 çağrıyı** kaydetti. İlk **5** ısınma çağrısının ölçüm dışında kalması betikteki deney ayarıdır. Çağrılar ardışık, `request_cache=false` ayarıyla yapıldı. Kanıt notunda aynı bilgisayarda Spark `r1` çalıştığı belirtiliyor. Eşzamanlı ES indeksleme hızı ve çok kullanıcılı sorgu yükü için kayıt bulunamadı. [Ölçüm CSV’si](../../kanit/olcumler.csv) · [ES sorgu betiği](../../is/es_sorgu_olcum.py) · [Sorgu kanıtı](../../kanit/es-sorgular.md)

| Ölçülen sorgu | Veri aralığı ve istek biçimi | İstemci p50 | İstemci p99 | ES `took` p99 | CSV anahtarları |
|---|---|---:|---:|---:|---|
| `/odeme` 5xx ayrıntısı | Veri kümesinin son olayına göre önceki bir saat, olay zamanı azalan ilk on belge | 8,46 ms | **115,99 ms** | 112 ms | `z9_es_arama_istemci_p50`, `z9_es_arama_istemci_p99`, `z9_es_arama_took_p99` |
| Yol ve kurum toplaması | `web-loglari` indeksinin tamamı, `durum >= 500`, yol kalıbı ve alt kurum türü kovaları | 6,93 ms | **93,26 ms** | 90 ms | `z9_es_toplama_istemci_p50`, `z9_es_toplama_istemci_p99`, `z9_es_toplama_took_p99` |

Bu iki istemci p99 değeri test koşulunda **200 ms** hedefini karşılıyor. İstemci süresi, sorgu isteği ile ayrıştırılmış yanıt arasındaki süreyi ölçer. `took`, Elasticsearch’ün bildirdiği sunucu süresidir. Mevcut koşuda p95 kaydı yok. Toplu yükleyici için **16,5 sn** (`z9_es_bulk_suresi`) ve **12.106 belge/s** (`z9_es_bulk_hizi`) kayıtları var. Zamanlama bulk ve son refresh’i kapsar. Ham veri okuması ve belge hazırlığı zamanlamadan önce gerçekleşir. Bu yükleme ölçüsü sorgu p99’u veya sürekli indeksleme kapasitesi olarak kullanılmaz. [Ölçüm CSV’si](../../kanit/olcumler.csv) · [ES yükleme kodu](../../is/es_yukle.py)

ES1’in Parquet özetinde **bir uyarı penceresi** (`z8_es1_uyari_pencere`) ve pencere başlangıcından Spark yazım zaman damgasına en büyük fark **480 sn** (`z8_es1_gecikme_baslangic_max`). Uyarının ES aramasında görünmesi, indeks yazımının ve refresh’in tamamlanmasına bağlı ayrı bir ölçümdür. Bu 480 sn değeri uçtan uca uyarı görünürlüğünü veya istemci p99’unu ölçmez. [Ölçüm CSV’si](../../kanit/olcumler.csv) · [ES1 özeti](../../kanit/akis-ozet-es1.txt) · [Elastic 8.15 arama görünürlüğü](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/near-real-time.html)

**G17 toplu özet ölçümü (3 milyon ham olayın sonuçları):** `toplu-ozet-saatlik` 24, `toplu-ozet-5xx-yol` 13, `toplu-ozet-5xx-kurum` 4, `toplu-ozet-gun-saat` 336 belge (`z9_toplu_saatlik_belge`, `z9_toplu_5xx_yol_belge`, `z9_toplu_5xx_kurum_belge`, `z9_toplu_gun_saat_belge`). CSV satır sayılarıyla eşleşme kontrol edildi. Günün en yüksek 5xx saati sorgusu 100 çağrı, 5 ısınma hariç, request_cache=false: istemci p50 5,6 ms, p99 10,16 ms, maksimum 13,5 ms; ES took p50 3 ms, p99 6 ms (`z9_es_toplu_patlama_*`). 15 yerel gün kovası döndü; 14 UTC günlük veri, son kısmi yerel günü de kapsar. Bu ölçüm 3 milyon ham belgenin sorgu testi değildir. Yükleyici dört indeksi silip yeniden kurar; deterministik kimlik tek başına atomik veya kesintisiz indeks yenilemesi sağlamaz. [Kod](../../is/es_toplu_yukle.py) · [Kanıt](../../kanit/es-sorgular.md)

**Önerilen doğrulama yöntemi**

1. G17 toplu özetlerini ve K2’nin kapanmış akış pencerelerini kullan. Kapsanan tarih aralığı, belge sayısı/boyutu, kaynak sürümü, makine, shard/replica, refresh ve sorgu filtrelerini kaydet.
2. Dört erişim desenini ayrı ölç. Temsilî kısa ve geniş tarih aralıklarını, güncel ve tarihsel sorguları, pano filtresi ve yanıt boyutunu kapsa. Z9 ayrıntı aramasını aynı veriyle kontrol koşusu olarak tekrar kullan.
3. Isınma çağrılarını ayrı tut. Başlangıç için sorgu ve yük koşulu başına en az 1.000 başarılı çağrı ve üç bağımsız koşu önerilir. Kuyruk gecikmesi yüksek veya sonuçlar koşular arasında değişkense örnek sayısını artır. Aynı sorgu karışımını önce yükleme olmadan, sonra temsilî eşzamanlı bulk/akış indekslemesi ve kullanıcı isteğiyle çalıştır.
4. İstemci süresini monoton saatle istek başlangıcından yanıtın tamamlanmasına ve ayrıştırılmasına kadar ölç. Hata, zaman aşımı ve yeniden deneme sayısını ayrıca raporla. Başarılı çağrıların p50, p95 ve p99’unu tek ve açıklanmış bir yüzdelik yöntemiyle hesapla. `took`, refresh sonrası görünürlük ve Kibana pano süresi ayrı tanısal ölçümlerdir.
5. Her sorgu ve yük koşulu için yöntem, örnek sayısı, veri hacmi, birim ve sonucu ortak CSV’ye kaydet. Kabulü her sorgunun istemci p99’u için **≤ 200 ms** ve raporlanan hata oranı ile birlikte değerlendir. Uyarının görünürlük süresini **600 sn** senaryo hedefiyle ayrıca karşılaştır.

## 10. Laboratuvar ve üretim ortamı karşılaştırması

| Ölçüt | Laboratuvarda mevcut | Üretimde öneri |
|---|---|---|
| Yerleşim | Compose, Elasticsearch’i tek düğümde, K2 mapping’leri indeks başına bir primary shard ve sıfır replica ile tanımlıyor. | Primary ve replica’ları farklı düğüm ve arıza alanlarına dağıt. Shard sayısını gerçek indeks büyüklüğü, yazım hızı, sorgu yayılımı, toparlanma süresi ve p99 ile belirle. |
| Veri yaşam döngüsü | Yerel olay indeksi ve iki akış özet indeksi. Ham loglar S3 katmanında. | Olay ayrıntısı ve özetler için ayrı saklama politikası kullan. Karttaki **365 gün ham veri** hedefini arşiv katmanında ele al. ES’yi yeniden kurulabilir servis katmanı olarak yönet. |
| Yetki ve işletim | Yerel geliştirme Compose ayarları ve sabit indeks isimleri. | TLS, kimlik doğrulama, sınırlı indeks/yazıcı yetkileri, yedekleme ve geri yükleme. Bulk hata oranı, shard dengesizliği, refresh ve sorgu p99’u izlenmeli. |

[Compose](../../docker-compose.yml) · [Mevcut indeks ayarları](../../is/es_mapping.json) · [Senaryo kartı](../../kanit/senaryo.txt) · [Z1 ölçek analizi](z1_olcek.md)

## 11. Eksik ölçümler ve ekip bağımlılıkları

| Sorumlu | Uyumsuzluk veya bekleyen girdi |
|---|---|
| K1/K2 · toplu sonuç entegrasyonu | G17 dört CSV’yi yükledi; zaman filtreli yol özeti ve Kibana özet veri görünümü ayrı geliştirme olarak kalır. |
| K1 ve K2 · sorgu sözleşmesi | Mevcut 5xx kanıtı `durum >= 500` filtresi ve olay sayımı kullanıyor. Z10 önerisi `500–599` ve ortak temiz veri sözleşmesi. Toplu özetlere geçilirse Kibana’da belge `count` yerine özet sayacının `sum`’ı kullanılmalı. Saatlik trafik için mevcut otomatik tarih kovası ile sabit saat ve yerel zaman dilimi uyumlandırılmalı. |
| K2 · akış panosu | En yavaş yol indeksi için veri görünümü var. Ayrı panel ve sorgu kanıtı bekliyor. Birden çok `deney` aynı indekslerde tutulursa pano amaçlanan deneyi filtrelemeli. |
| K2 · yeniden yükleme ve mapping | Mevcut yükleyicinin indeksleri yeniden kurma davranışı akış indeksleri için de geçerli. Strict mapping, yeni özet alanlarının mevcut indekslere doğrudan yazılmasını engeller. Özet alias’ları, kalıcı kimlik, yeniden oynatma ve ES–Parquet sayım uzlaştırması ekipçe belirlenecek. |
| K2 ve K3 · Z10 uyumu | Ekip kararı: S3 ham sentetik IP korunur, ES son oktet maskeler, pano/rapor ham IP göstermez, özetler IP içermez. Üretim saklama ve erişim uygulaması ayrıca doğrulanmalı. |
| K2 ve K3 · ölçüm | Saatlik trafik, iki akış sorgusu ve zaman filtreli Spark tabanlı yol sorgusunun istemci p50/p95/p99’u. Eşzamanlı ES yazımı, hata oranı, uçtan uca uyarı görünürlüğü ve yeniden yazma sonrası belge eşleşmesi. Beklenen pano kullanım sıklığına ekip onayı. |

[ES sorgu betiği](../../is/es_sorgu_olcum.py) · [ES yükleyici](../../is/es_yukle.py) · [Kibana panosu](../../is/kibana_pano.py) · [Z10 veri kalitesi](z10_veri_kalitesi.md) · [Ölçüm CSV’si](../../kanit/olcumler.csv)

## 12. Sonuç

Adım 9 ve Z6’nın erişim deseni tablosu, gerekçeli servis seçimi, gömme ve referans kararı, belge kimliği ve shard anahtarı değerlendirmesi bu belgede karşılanıyor. K2’nin sürümdeki kodu iki akış özetine yazım sağlıyor ve geçmiş log sorgularının iki istemci p99 ölçümü laboratuvarda senaryo sınırı içinde. G17 ile Spark toplu sonuçları CSV üzerinden dört servis indeksine bağlandı ve günün en yüksek 5xx saati sorgusu p99 10,16 ms ölçüldü. Diğer erişim desenlerinin ayrı ölçümü ve ES hedefinde yeniden oynatma kanıtı bekliyor. [Ödevle ilişkili ölçüm kayıtları](../../kanit/olcumler.csv) · [Akış işi](../../is/akis_log.py)

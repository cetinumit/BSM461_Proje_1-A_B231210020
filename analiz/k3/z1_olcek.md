# Z1 — Ölçek ve Eşik Kararı

BSM461 · B231210020 · Şablon 1 · Web sunucu log analizi

## 1. Amaç

Bu çalışma, üretim senaryosunda biriken ham log hacmini ve akışın tepe yükünü hesaplar, günlük işleme ve arşiv hacmine H1 eşiklerini uygular ve ölçeğe göre kapasite kararını gerekçelendirir. Raporun 4. bölümü için Proje-Odevi.pdf’deki Adım 4 (s. 10), Z1 (s. 18) ve değerlendirme ölçütleri (s. 24–25) ile Big_Data_Proje_Roadmap_v2.docx’teki K3 görev tanımını esas alır.

## 2. Senaryo ve ölçüm girdileri

| Kategori | Girdi | Değer ve kaynak |
|---|---|---|
| Senaryo gereksinimi | Ortalama hız, tepe çarpanı, ham saklama | `R₀ = 300 istek/s`, `P = 4` (en yoğun saat), `D = 365 gün`. |
| Senaryo gereksinimi | Akış cevabı ve geç veri | Cevap en geç **600 sn**. Olayların **%1’i** en fazla **2 dk** geç gelir. Geç kaldığı için sayıma girmeyen olayların üst sınırı **%1**. |
| Senaryo gereksinimi | Servis sorgusu gecikmesi | **p99 ≤ 200 ms**. |
| Gerçek ölçüm | Ham arşiv boyutu girdisi, `B` | **179,0 bayt/olay**. Toplu örnekte **200.000** JSON satırının UTF-8 içerik ortalaması. CSV anahtarları `toplu_ort_olay_boyutu` ve `toplu_satir_sayisi`. |
| Gerçek ölçüm | Kafka örneğinin olay boyutu | **178,8 bayt/olay**. **50** Kafka mesajının JSON içeriğinden hesaplanmış örneklem ortalaması. Örneklem boyutu CSV’nin yöntem alanında. Anahtar `akis_ort_olay_boyutu`. |
| Tasarım varsayımı | Olay bütçesi ve büyüme | Her istek için bir ham log olayı. `m = 1, 10, 100` büyüme senaryolarında ortalama hız ölçeklenir. Olay boyutu, tepe çarpanı ve saklama süresi sabit tutulur. |

179,0 bayt, ham dosya içeriği tahmininin temelidir. 178,8 bayt, ayrı bir Kafka yükü örneklemini temsil eder ve arşiv hesabına katılmaz. Veri sözlüğündeki `bayt` alanı HTTP yanıt boyutunu ifade eder. Olay boyutu, log kaydının tamamının JSON olarak serileştirilmiş uzunluğudur. [Senaryo kartı](../../kanit/senaryo.txt) · [Ölçüm CSV’si](../../kanit/olcumler.csv) · [Veri sözlüğü](../veri_sozlugu.md)

## 3. Ölçek hesaplama formülleri

`S = 86.400 sn/gün` (24 × 60 × 60). Ondalık birimler kullanıldı. `1 MB = 10⁶ bayt`, `1 GB = 10⁹ bayt`, `1 TB = 10¹² bayt`.

| Büyüklük | Formül | Birim |
|---|---|---|
| Ortalama olay hızı | `R = R₀ × m` | olay/s |
| Tepe olay hızı | `T = R × P` | olay/s |
| Günlük olay sayısı | `N_gün = R × S` | olay/gün |
| Yıllık olay sayısı | `N_365 = N_gün × D` | olay/365 gün |
| Ortalama veri giriş hızı | `I_ort = R × B / 10⁶` | MB/s |
| Tepe veri giriş hızı | `I_tepe = T × B / 10⁶` | MB/s |
| Günlük ham hacim | `V_gün = N_gün × B / 10⁹` | GB/gün |
| 365 günlük ham hacim | `V_365 = N_365 × B / 10¹²` | TB/365 gün |

Model, **tek kopya ham JSON olay içeriğini** kapsar. JSONL satır ayırıcıları, Kafka anahtarları ve protokol ek yükü, nesne deposu üst verisi, çoğaltma, indeksler, checkpoint, işlenmiş tablolar, yedekler ve işletim kapasitesi payı kapsam dışındadır. Giriş hızları ham içeriğin hızıdır. Fiziksel ağ ve disk bütçesi bu ek yüklerle ayrıca boyutlandırılır.

## 4. Mevcut ölçek

| Büyüklük | 1× | Kategori |
|---|---:|---|
| Ortalama olay/s | 300 | Senaryo gereksinimi, bir istek başına bir olay varsayımıyla |
| Tepe olay/s | 1.200 | Matematiksel hesap |
| Günlük olay sayısı | 25.920.000 | Matematiksel hesap |
| Yıllık olay sayısı (365 gün) | 9.460.800.000 | Matematiksel hesap |
| Ortalama veri giriş hızı | 0,0537 MB/s | Matematiksel hesap |
| Tepe veri giriş hızı | 0,2148 MB/s | Matematiksel hesap |
| Günlük ham hacim | 4,63968 GB | Matematiksel hesap |
| 365 günlük ham hacim | 1,6934832 TB | Matematiksel hesap |

## 5. 10x ve 100x büyüme

| Büyüklük | 10× | 100× |
|---|---:|---:|
| Ortalama olay/s | 3.000 | 30.000 |
| Tepe olay/s | 12.000 | 120.000 |
| Günlük olay sayısı | 259.200.000 | 2.592.000.000 |
| Yıllık olay sayısı (365 gün) | 94.608.000.000 | 946.080.000.000 |
| Ortalama veri giriş hızı | 0,537 MB/s | 5,37 MB/s |
| Tepe veri giriş hızı | 2,148 MB/s | 21,48 MB/s |
| Günlük ham hacim | 46,3968 GB | 463,968 GB |
| 365 günlük ham hacim | 16,934832 TB | 169,34832 TB |

Bu tablodaki sonuçlar, bölüm 2’deki büyüme varsayımıyla bölüm 3 formüllerinden hesaplandı.

## 6. Ortalama ve tepe yük kararı

**Depolama.** Saklama hacmi, saklama süresi boyunca gelen olayların toplamıdır. Senaryodaki ortalama hız, yoğun ve sakin saatleri bir günlük toplamda temsil eder. Tepe hızını bütün saklama süresine yaymak yoğun saatin sürekli devam ettiğini varsayardı. Arşivin boş kapasitesi ve yazım hızı ayrıca yoğun saat, yeniden işleme ve işletim ek yükleri için planlanmalıdır.

**Akış.** Kafka’dan okuma, Spark mikro-yığınları, S3 yazımı ve servis çıktısının güncellenmesi tepe sırasında gelen işi kaldırabilmelidir. İşleme hızı giriş hızının altında kaldığında ofset birikimi artar ve pencere sonuçları geç görünür. Kesinti sonrasında bu birikimi eritecek işlem payı da gerekir. Kabul ölçütleri, uyarı kararının **600 sn** içinde erişilebilir olması ve geç veri nedeniyle sayıma girmeyen olay payının **%1** sınırında kalmasıdır. **200 ms p99**, servis sorgusunun yanıt bütçesidir. [Senaryo kartı](../../kanit/senaryo.txt)

## 7. H1 eşik tablosuna göre mimari karar

| Veri hacmi | H1’de uygun görülen yaklaşım |
|---|---|
| 1 GB altı | pandas, Excel veya R ile tek makine. |
| 1–10 GB | pandas/Polars, Parquet veya DuckDB. |
| 10–100 GB | DuckDB ya da Polars ile disk üzerinden işleme. |
| 100–500 GB | Disk tabanlı işlemle tek makine hâlâ kullanılabilir. |
| 500 GB – birkaç TB | Güçlü tek sunucu veya küçük küme. Karar ölçümle verilir. |
| Birkaç TB üzeri ve sürekli büyüyen veri | Spark ve dağıtık depolama. |

*Ders notu referansı · BSM 461 Büyük Veriye Giriş, Hafta 1 Ders Notu (H01-ders-notu.pdf), s. 11/32, Bölüm 7, “Tek Makine 2026’da Nereye Kadar Gider?”; orijinal PDF sayfası üzerinden doğrulanmıştır.*

Karşılaştırmada **bir günlük ham veri**, günlük toplu iş için örnek çalışma kümesi olarak kullanıldı. Birden çok günü tarayan sorgunun çalışma kümesi seçilen tarih aralığına ve okunan sütunlara bağlıdır. Saklama sütunu, çevrim içi tutulacak ham veri toplamını gösterir.

| Ölçek | Bir günlük işleme | Ham arşiv ve üretim kararı |
|---|---|---|
| 1× | **4,63968 GB**, H1’in **1–10 GB** bandında. Tarih filtreli günlük sorgular için tek makine makul bir aday. | **1,6934832 TB**, **500 GB – birkaç TB** bandında. Yeterli disk ve I/O’ya sahip güçlü tek sunucu veya küçük küme ölçümle değerlendirilebilir. Dayanıklı arşiv için depolamayı işlem düğümünden ayırmak daha uygun bir üretim tasarımıdır. |
| 10× | **46,3968 GB**, **10–100 GB** bandında. Tek sunucuda disk üzerinden Parquet taramak mümkün olabilir. Eşzamanlı yük ve tamamlanma süresi ölçülmeli. | **16,934832 TB** sürekli büyüyen ham veri için dağıtık nesne deposu önerilir. Günlük işler süre hedefini aşarsa Spark yürütücüleri ayrıca ölçeklenir. |
| 100× | **463,968 GB**, **100–500 GB** bandının üst tarafında. Tek, seçici disk sorgusu hâlâ değerlendirilebilir. Sürekli akışla eşzamanlı uzun taramalar üretim kümesi için ölçülmelidir. | **169,34832 TB** ham arşiv ve sürekli giriş, dağıtık depolama ve dağıtık akış/toplu işleme planını gerektirir. |

**Net karar:** 1× için günlük 4,64 GB toplu işleme tek makineyle yapılabilecek hacimdedir (üretim kapasitesi henüz ölçülmedi). 1,69 TB yıllık ham arşiv için büyüme ve dayanıklılık nedeniyle dağıtık nesne deposu tercih edilir; H1 bu hacimde güçlü tek sunucuyu da mümkün görür.

**Geliştirme ortamı.** Compose’un tek makine düzeni örnek veri üzerinde bileşenleri ve sorguları doğrulamak için kullanılabilir. **Üretim ortamı.** Tek makinenin günlük işi tamamlayabilmesi, eşzamanlı akış, sorgu ve arşiv ihtiyaçlarının karşılandığını kendi başına göstermez. Karar, işlenen aralığa, makinedeki kaynak rekabetine, gecikme bütçesine ve arıza sonrası toparlanmaya dayanmalıdır. [Compose](../../docker-compose.yml)

## 8. İlk darboğaz kararı ve diğer riskler

| Bileşen | Darboğaz oluşturabileceği koşul ve gözlem |
|---|---|
| Kafka | Sıcak IP tek bir bölümü doldurduğunda veya broker diski ve ağ doygunluğa ulaştığında bölüm bazında lag ve üretici gecikmesi artabilir. Yerel tek bölümde `z8_kapasite_uretici_acks_all` medyanı **132.918,8 kayıt/s** (6 koşu), `z8_kapasite_tuketici` medyanı **52.843,4 mesaj/s** (3 koşu). Bu testler Kafka’ya ait. Mevcut **1.200 olay/s** tepe için Kafka aktarımı güçlü bir ilk darboğaz adayı görünmüyor. **120.000 olay/s** tepe ise tek bölüm tüketim medyanının üzerinde. Daha fazla bölümün toplam aktarımı, broker paylaşımı ve anahtar dağılımıyla birlikte ölçülmelidir. |
| Spark | Tek makinede toplu ve akış işleri aynı kaynaklar için yarışır. Tekilleştirme ve pencere durumu, shuffle, bellek taşması ve checkpoint gecikmesi mikro-yığın süresini artırabilir. Normal koşuda pencere başlangıcından yazım zaman damgasına en büyük fark **480 sn** (`z8_g10_gecikme_baslangic_max`). Kafka kesinti koşusunda bu fark **690 sn** (`z8_g12_gecikme_baslangic_max`), pencere bitişinden en büyük fark **390 sn** (`z8_g12_gecikme_bitis_max`). Kesinti koşusunda **0** uyarı penceresi var (`z8_g12_uyari_pencere`). Bu nedenle 690 sn, 600 sn’lik bütçenin aşılabileceğine işaret eden pencere ölçüsüdür. Tetiklenen bir uyarının uçtan uca gecikmesi henüz ölçülmedi. |
| SeaweedFS | Ham arşiv, toplu tarama, akış Parquet çıktıları ve checkpoint aynı depoyu kullandığında disk, ağ ve nesne istekleri birbirini etkileyebilir. Küçük dosyalar arttığında listeleme ve açma işi büyür. Yerel dağıtımda veri tek servis düğümündeki volume üzerinde tutuluyor. Yazım hızı, nesne sayısı/boyutu ve eşzamanlı okuma-yazma gecikmesi ölçülmeli. |
| Elasticsearch | Gerçek analiz sonuçları indekslenirken arama ve pano toplamaları aynı disk, CPU ve belleği paylaşır. Yüksek indeks hızı, geniş zaman aralığı veya sıcak shard sorgu p99’unu yükseltebilir. Compose tek düğüm tanımlıyor. 200 bin ham kayıt deneyinde 199.223 belge, 29,7 MB indeks ve arama/toplama p99 değerleri 115,99 / 93,26 ms ölçüldü (`z9_es_yuklenen_belge`, `z9_es_indeks_boyutu`, `z9_es_arama_istemci_p99`, `z9_es_toplama_istemci_p99`); eşzamanlı yük ve 3 milyon ham olay için genellenemez. G17’de 3 milyonluk deneyin küçültülmüş 336 gün-saat belgesinde günlük patlama sorgusu p99 10,16 ms ölçüldü (`z9_es_toplu_patlama_istemci_p99`); ham olay kapasitesini ölçmez. |

**IP çarpıklığı.** Toplu veride en sık IP’nin payı **%17,39** (`toplu_en_cok_ip_payi`). Kafka’da aynı IP aynı bölüme gittiğinde, bölüm eklemek o IP’nin trafiğini kendi arasında bölmez. Altı bölümlü gerçek örnekte en dolu bölüm / ortalama **1,409** (`z8_akis_bolum_en_dolu_ort`). Toplu IP’lerin Kafka bölümleyicisiyle yeniden dağıtımında bu oran altı bölümde **1,418**, on iki bölümde **2,501** (`z8_kafka_6bolum_en_dolu_ort`, `z8_kafka_12bolum_en_dolu_ort`). Bunlar alternatif bölüm sayılarının dağılım karşılaştırmasıdır. Spark tarafında IP’ye deterministik tuz ekleme deneyinde en dolu bölüm / ortalama **2,224’ten 1,352’ye** düştü (`z3_ip_en_dolu_ort`, `z3_ip_tuzlu_en_dolu_ort`). Spark toplamasında tuzlu kısmi sonuçlar birleştirilebilir. Kafka anahtarı tuzlanırsa aynı IP farklı bölümlere gidebilir ve IP başına bölüm sırası korunamaz. [Ölçüm CSV’si](../../kanit/olcumler.csv) · [Kafka konu tasarımı](../../kanit/kafka-konu.txt)

**İlk tıkanması beklenen bileşen: Spark Structured Streaming (durumlu mikro-yığın işleme).** Sağlıklı servislerle artan yük altında pencere toplaması ve sekiz alanlı tekilleştirmenin state, shuffle ve checkpoint maliyeti, tek makinede toplu işle de kaynak paylaşması nedeniyle öncelikli kapasite riskidir. Kafka bileşen testindeki tüketim medyanı 52.843,4 mesaj/s iken senaryo tepesi 1.200 olay/s’dir; bu, Kafka’nın tüm hat kapasitesini kanıtlamaz. S3 I/O, Spark’ın bu darboğazını ağırlaştırabilecek bir bağımlılıktır; ayrı bir birinci aday olarak seçilmemiştir. Bu mühendislik tahmini, ölçülmüş doygunluk sonucu değildir. G12 koşusunda Kafka **61 sn** kapalı (`z11_kafka_durma_suresi`), toplam **88 sn** erişilemez kaldı ve Spark işi durdu (`z11_kafka_erisilemez_toplam`, `z11_spark_is_bitis`). Elle yeniden başlatmaya kadar **131 sn** geçti (`z11_spark_elle_yeniden_baslatma_gecikmesi`). Birikmiş mikro-yığın **11.976 satır** içerdi ve tetik yürütmesi **6.220 ms** sürdü (`z11_birikmis_yigin_satir`, `z11_birikmis_yigin_sure`). Bunlar yerel kesinti ve toparlanma gözlemleri. Sürekli tepe yük altında ilk doyan bileşen, gecikme ve kaynak kullanımının aynı koşuda ölçülmesiyle belirlenebilir. [Ölçüm CSV’si](../../kanit/olcumler.csv) · [Kafka kesinti deneyi](../../kanit/kirilma-deneyi-kafka.md)

## 9. Parquet hacim değerlendirmesi

K1'in `is/bicim_olcum.py` deneyi 3 milyon ham satırı aynı sekiz alanla üç kodekte yazar; temizlik deneyiyle karıştırılmaz. Boyutlar MB olarak yuvarlanmıştır. Aşağıdaki oranlar CSV'de daha hassas baytlardan hesaplanarak kaydedilen deney göstergeleridir.

| Biçim | Boyut (MB) | JSON/Parquet oranı | 5xx yol sorgusu, 5 tekrar ortalaması (sn) |
|---|---:|---:|---:|
| JSON | 540,0 | — | 0,593 |
| Parquet Snappy | 53,1 | 10,16 | 0,135 |
| Parquet Zstd | 39,0 | 13,86 | 0,110 |
| Parquet Gzip | 38,7 | 13,97 | 0,120 |

Kaynak: `z2_json_boyut`, `z2_parquet_{snappy,zstd,gzip}_boyut`, `z2_json_parquet_{snappy,zstd,gzip}_oran`, `z2_sorgu_{json,snappy,zstd,gzip}_sure` (kanit/olcumler.csv). Zstd, boyut ve ölçülen hedef sorgu süresi arasında uygun tercih; tüm sütun okumasında Snappy daha hızlıdır (0,155 sn; Zstd 0,162 sn). Bu nedenle genel bir hız üstünlüğü iddiası yoktur.

Ölçülen 13,86 oranının üretimde sabit kalacağı varsayımıyla 1× analitik kopya yaklaşık **0,335 GB/gün, 0,122 TB/365 gün** olur. Bu bir tahmindir; gerçek temiz/enriched Parquet şeması ve dağılımı farklı olabilir. Ham JSON saklama ihtiyacının yerine geçmez. Hesaplar `kanit/hesaplar.csv` dosyasındadır.

## 10. Sonuç ve mimari öneriler

- **1×.** Yerelde mevcut Compose ile geliştirme yapılabilir. Üretimde tepe koşusuyla doğrulanmış akış kapasitesi ve bağımsız, dayanıklı ham arşiv hedeflenmeli. Kafka ve Spark yeniden başlatma davranışı, birikimi eritme süresiyle birlikte değerlendirilmelidir.
- **10×.** Arşivi dağıtık nesne deposuna taşıyıp tarih bazında tarama, Parquet dosya birleştirme ve özet tablolarla toplu I/O’yu sınırlamak uygun adaydır. Spark kaynakları toplu iş ve akış için ayrılabilir. Kafka bölüm sayısı ölçülen lag ve IP dağılımına, indeksleme kaynakları sorgu p99’una göre ayarlanmalıdır.
- **100×.** Çok broker’lı Kafka, dağıtık Spark ve nesne deposu birlikte planlanmalıdır. Bölüm seçimi, sıcak IP, state boyutu ve arıza sonrası yeniden okuma yüküyle sınanmalıdır. Elasticsearch kapasitesi arama ile yazım eşzamanlıyken ölçülmeli. Ham arşiv ve sıcak arama indeksleri için ayrı kapasite bütçeleri kullanılmalıdır.

**365 günlük ham saklama durumu · Karşılandığı doğrulanamıyor.** Toplu üretici ham JSON’u `ham/log/` altına yazar. Normal akış yolu, analitik Parquet sonuçlarını ve checkpoint’i `islenmis` kovasına yazar. Compose ve incelenen işlerde Kafka’daki ham olayları sürekli ve eksiksiz arşivleyen bir yol ve 365 günlük yaşam döngüsü politikası tanımlı görünmüyor. Üretim önerisi, Kafka’nın saklama süresi içinde her bölümün ofset aralıklarını kaydeden tekrar çalıştırılabilir bir ham arşiv işi, nesne deposunda kapasite ve saklama politikası, arşiv bütünlüğü kontrolü ve geri okuma denemesidir. [Üretici](../../araclar/uretici.py) · [Akış işi](../../is/akis_log.py) · [Compose](../../docker-compose.yml)

## 11. Eksik ölçümler

| Bekleyen girdi | Karara etkisi |
|---|---|
| Senaryo tepesinde tam hat koşusu. Üretim ve tüketim hızı, bölüm lag’i, Spark mikro-yığın süresi, durum boyutu, shuffle ve bellek taşması, S3 I/O | İlk kapasite sınırının belirlenmesi ve tek makine kararının doğrulanması. |
| Yoğun yük ve kesinti altında tetiklenmiş uyarının erişilebilir olma süresi ve geç veriye bağlı kayıp | 600 sn cevap ve %1 kayıp hedeflerinin doğrulanması. |
| Elasticsearch eşzamanlı indeksleme ve sorgu koşusu; 3 milyon ham olayda ve ölçülmemiş erişim desenlerinde p99 | 200 ms servis hedefi ve arama katmanı kapasitesi. |
| Ham arşiv kapsamı, saklama ve geri okuma kanıtı | 365 gün saklama gereksiniminin ve arşiv tasarımının doğrulanması. |

## 12. Ayrı hesap CSV’sindeki değerler

Aşağıdaki satırlar matematiksel hesap olarak `kanit/hesaplar.csv` dosyasına yazılmıştır. Ortak ölçüm CSV’sine eklenmez. **Kart** senaryonun `R₀`, `P` ve `D` girdilerini, **B** CSV’deki `toplu_ort_olay_boyutu` kaydını, **m** ise 1×, 10× ve 100× ölçek çarpanlarını gösterir. 1× ortalama hız doğrudan senaryo kartı girdisidir. [Senaryo kartı](../../kanit/senaryo.txt) · [Ölçüm CSV’si](../../kanit/olcumler.csv)

| Önerilen `ne` anahtarı | `sonuc` | `birim` | Formül ve kaynak |
|---|---:|---|---|
| `z1_1x_tepe_olay_s` | 1200 | olay/s | `R × P` · Kart, m |
| `z1_1x_gunluk_olay` | 25920000 | olay/gün | `R × 86400` · Kart, m |
| `z1_1x_yillik_olay` | 9460800000 | olay/365 gün | `N_gün × D` · Kart, m |
| `z1_1x_ortalama_giris` | 0.0537 | MB/s | `R × B / 10⁶` · Kart, B, m |
| `z1_1x_tepe_giris` | 0.2148 | MB/s | `T × B / 10⁶` · Kart, B, m |
| `z1_1x_gunluk_ham_hacim` | 4.63968 | GB/gün | `N_gün × B / 10⁹` · Kart, B, m |
| `z1_1x_yillik_ham_hacim` | 1.6934832 | TB/365 gün | `N_365 × B / 10¹²` · Kart, B, m |
| `z1_10x_ortalama_olay_s` | 3000 | olay/s | `R₀ × m` · Kart, m |
| `z1_10x_tepe_olay_s` | 12000 | olay/s | `R × P` · Kart, m |
| `z1_10x_gunluk_olay` | 259200000 | olay/gün | `R × 86400` · Kart, m |
| `z1_10x_yillik_olay` | 94608000000 | olay/365 gün | `N_gün × D` · Kart, m |
| `z1_10x_ortalama_giris` | 0.537 | MB/s | `R × B / 10⁶` · Kart, B, m |
| `z1_10x_tepe_giris` | 2.148 | MB/s | `T × B / 10⁶` · Kart, B, m |
| `z1_10x_gunluk_ham_hacim` | 46.3968 | GB/gün | `N_gün × B / 10⁹` · Kart, B, m |
| `z1_10x_yillik_ham_hacim` | 16.934832 | TB/365 gün | `N_365 × B / 10¹²` · Kart, B, m |
| `z1_100x_ortalama_olay_s` | 30000 | olay/s | `R₀ × m` · Kart, m |
| `z1_100x_tepe_olay_s` | 120000 | olay/s | `R × P` · Kart, m |
| `z1_100x_gunluk_olay` | 2592000000 | olay/gün | `R × 86400` · Kart, m |
| `z1_100x_yillik_olay` | 946080000000 | olay/365 gün | `N_gün × D` · Kart, m |
| `z1_100x_ortalama_giris` | 5.37 | MB/s | `R × B / 10⁶` · Kart, B, m |
| `z1_100x_tepe_giris` | 21.48 | MB/s | `T × B / 10⁶` · Kart, B, m |
| `z1_100x_gunluk_ham_hacim` | 463.968 | GB/gün | `N_gün × B / 10⁹` · Kart, B, m |
| `z1_100x_yillik_ham_hacim` | 169.34832 | TB/365 gün | `N_365 × B / 10¹²` · Kart, B, m |

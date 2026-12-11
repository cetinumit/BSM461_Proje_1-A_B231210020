# Z10 — Veri Kalitesi ve Bulgular

BSM461 · B231210020 · Şablon 1 · Web sunucu log analizi

## 1. Amaç ve kapsam

Bu çalışma, üreticinin bilinçli olarak eklediği kusurları, bu kusurların toplu ve akış hatlarındaki etkisini ve raporun iki toplu bulgusu için gereken veriyi inceler. Ödev yönergesindeki Adım 3 veri sözlüğü, kusur örnekleri ve KVKK notunu, Adım 6 eksik alan, boş değer ve tekrar sayımını, Adım 8 ise temizleme kararının gerekçesini ve iki toplu soruya ait grafikleri ister. Z10, grafiklerin altında birer bulgu cümlesi de ister. Ekip yol haritasına göre toplu temizliği K1 uygular, K2 akış kanıtlarını sağlar, K3 kalite değerlendirmesini ve görselleştirmeyi derler. Dayanaklar Proje-Odevi.pdf, Adım 3 (s. 9–10), Adım 6 (s. 11), Adım 8 (s. 12–13), Z10 (s. 20) ve Big_Data_Proje_Roadmap_v2.docx, görev dağılımı.

Sayısal sonuçların kaynağı `kanit/olcumler.csv` dosyasıdır. Deney notları ve kod, koşunun kapsamını, yöntemini ve mevcut davranışı açıklamak için kullanıldı. Çalışma zamanı ayarları tasarım veya deney koşulu, bölüm 12’deki türetimler matematiksel hesap, bölüm 7–9’daki yeni mekanizmalar öneri olarak belirtilmiştir. [Ölçüm CSV’si](../../kanit/olcumler.csv) · [Veri sözlüğü](../veri_sozlugu.md)

## 2. Dört bilinçli veri kusuru

### Çarpık anahtar dağılımı

Üretici log olayları için IP’yi Zipf dağılımıyla seçer. Sık IP’lerin payı yüksektir ve meşru trafik deseninin parçasıdır. Toplu ham veride en sık IP **%17,39**, ilk on IP **%46,43** paya sahiptir (`toplu_en_cok_ip_payi`, `toplu_ilk10_ip_payi`). İlk Kafka profilinde en sık anahtarın payı **%17,17** (`akis_en_cok_ip_payi`). Bunlar ayrı örneklemlerdir.

Kafka bölüm anahtarı IP olduğu için bir sıcak IP’nin yükü tek bölüme düşer. Spark’ta IP ile bölümleme veya JOIN, aynı anahtara ait satırların belirli görevlerde toplanmasına yol açabilir. `is/bolumleme_olcum.py` deterministik IP tuzlamasını ölçer. Mevcut Kafka üreticisi IP anahtarını korur, mevcut toplu işte tuzlama uygulanmaz. Öneri, geçerli yoğun trafiği korumak ve Spark’ta çarpıklık maliyeti doğrulanırsa tuzlu kısmi toplamları yeniden IP düzeyinde birleştirmektir. Kafka anahtarı değişirse bölüm dağılımı ve bölüm içi sıra etkisi yeniden ölçülmelidir. [Üretici](../../araclar/uretici.py) · [Bölümleme ölçümü](../../is/bolumleme_olcum.py) · [Kafka konu tasarımı](../../kanit/kafka-konu.txt)

### Geç gelen olaylar

Akış üreticisi seçilen olayların `olay_zamani` alanını gönderimden önceye çeker. İlk Kafka profilinde Kafka mesaj zamanı ile olay zamanı arasındaki farkı en az **30 sn** olan **14 mesaj** (%1,33), en büyük fark **1,98 dk** (`akis_gec_olay`, `akis_gec_orani`, `akis_en_buyuk_gecikme`). Toplu üretici tarihsel olayları dosyaya yazar, bu veri kümesinde akıştaki Kafka zaman farkı ölçümü uygulanmadı.

Geç olaylar sonradan kapanmış pencerelere ait olabilir. Akış işi olay zamanı watermark’ı ile pencere sonuçlarını kesinleştirir ve geçlik, sayımı veya 5xx oranını etkileyebilir. Bölüm 4, gönderim gecikmesi, Spark’ın elediği satırlar ve pencere farkı için farklı CSV anahtarlarını gösterir. Öneri, kart koşullarındaki ayarı temel almak, geçlik sınırını aşan geçerli olaylar için yeniden uzlaştırma yolu tasarlamak ve akış kaybını ayrı izlemektir. [Akış işi](../../is/akis_log.py) · [Watermark deneyi](../../kanit/watermark-deneyi.md)

### Tekrar eden olaylar

Üretici bazı olayları birebir ikinci kez yazar veya yayınlar. Tekrar fazlası, her eşitlik grubunda ilk nüshadan sonraki satırların toplamıdır. Ham toplu dosyalarda **402** tekrar fazlası (`toplu_tekrar_fazlasi`), ilk Kafka profilinde **4** tekrar fazlası (`akis_tekrar_fazlasi`) kaydedilmiştir. Toplu sorgudaki 5xx sayımına etkisi bölüm 3’te, daha sonraki koşularda geçerli Kafka mesajlarındaki tekrar sayıları bölüm 5’te yer alır.

Güncel toplu iş, sekiz zorunlu alanın null kontrolünden sonra sekiz alanla tekilleştirir; zaman dönüşümü bundan sonra yapılır. Akış, zorunlu alanları geçen olayları sekiz alan üzerinden `dropDuplicatesWithinWatermark` ile işler. Üreticinin ağ yeniden denemelerinde kullandığı idempotent mod, uygulamanın bilerek ikinci kez yayınladığı kopyaları tekilleştirmez. Aynı IP ve yoldaki sonradan gerçekleşen başka bir HTTP isteği korunmalıdır. Öneri, üretimde yeniden denemelerde değişmeyen olay kimliği kullanmak, mevcut sentetik veri için olay zamanı dahil tam alan eşitliğini korumaktır. [Üretici](../../araclar/uretici.py) · [Toplu iş](../../is/toplu_is.py) · [Akış işi](../../is/akis_log.py)

### Kirli kayıtlar

Üreticinin `kirlet` fonksiyonu `olay_zamani` dışındaki bir alanı kaldırır veya `null` yapar. Örneğin olmayan `yol`, yol bazlı dağılımı, `null` olan `durum` ise 5xx hesabının sınıflandırmasını etkiler. Toplu profilde **193 eksik alanlı**, **182 null değerli** ve birleşimde **375 kirli satır** vardır (`toplu_kirli_eksik_alan`, `toplu_kirli_null_deger`, `toplu_kirli_kayit`). İlk akış profilinde **5 kirli mesaj** vardır (`akis_kirli_kayit`). Boş metin, hatalı biçim, tip ve değer aralığı ayrıca sayılmalıdır.

Güncel toplu iş açık şemada sekiz alanın null kontrolünü yapar, kusurlu alan adlarıyla ayrı Parquet karantinasına yazar; boş metin ve dönüştürülemeyen zaman için ayrıca kapsamlı filtre yoktur. Akış ayrıştırılmış sekiz alandan herhangi biri `null` olan mesajı `kirli` çıktısına ayırır. Öneri, eksik alan, açık `null`, boş metin, tip hatası ve değer aralığı için ortak doğrulama kuralları ve karantina nedenleri kullanmaktır. [Kusur profili](../kusur_ornekleri.py) · [Toplu iş](../../is/toplu_is.py) · [Akış işi](../../is/akis_log.py)

## 3. Toplu veri kalitesi ölçümleri

Bu paragraf önceki 200 binlik profilin kapsamıdır; yeni 3 milyonluk koşuyla birleştirilmez. Kapsam, `s3://ham/log/` altındaki o günkü ham JSONL örneğidir. Veri sözlüğü, üretim girdisi olarak 9–10 Aralık 2026 UTC tarihli dosyaları belgeliyor. Ölçüm CSV’sindeki `toplu_satir_sayisi` sonucu **200.000 satır**. `analiz/kusur_ornekleri.py` tekrarları JSON satırının birebir metin eşitliğiyle, Z3 bölümlendirme deneyi ise ayrıştırılmış sekiz alanın eşitliğiyle ölçer. İki yöntem bu örnekte aynı tekrar fazlasını vermiştir (`toplu_tekrar_fazlasi` ve `z3_tekrar_fazlasi`). Toplu kirli kayıt payı **%0,188** (`toplu_kirli_orani`), tekrar fazlası payı **%0,201** (`toplu_tekrar_orani`). [Ölçüm CSV’si](../../kanit/olcumler.csv) · [Veri sözlüğü](../veri_sozlugu.md)

| Z3 karşılaştırması | Ölçülen sonuç | CSV anahtarı |
|---|---:|---|
| IP ile en dolu Spark bölümünün ortalamaya oranı | 2,224 | `z3_ip_en_dolu_ort` |
| Deterministik tuzlu IP ile aynı oran | 1,352 | `z3_ip_tuzlu_en_dolu_ort` |
| Ham veride ve yalnız tekilleştirme sonrasında `durum >= 500` sayısı | 13.209 → 13.176 satır | `z3_5xx_dedupsuz`, `z3_5xx_dedupli` |
| Aynı karşılaştırmada 5xx payı | %6,6045 → %6,6013 | `z3_5xx_orani_dedupsuz`, `z3_5xx_orani_dedupli` |

Z3 karşılaştırması, tam kalite filtresi uygulanmadan tekilleştirmenin etkisini gösterir. Kaydedilen 5xx toplamları, yol bazında sıralama için gereken nihai çıktıdan farklı kapsamda alınmıştır. [Bölümleme ve tekrar ölçüm kodu](../../is/bolumleme_olcum.py) · [Ölçüm CSV’si](../../kanit/olcumler.csv)

## 4. Akış veri kalitesi ölçümleri

İlk Kafka profili `analiz/kusur_ornekleri.py` ile okunmuş **1.054 mesajı** kapsar (`akis_mesaj_sayisi`). Bu profilde gecikme ve tekrar hesabının girdisi ham mesajlardır. Aşağıdaki koşularda `is/akis_ozet.py` her deneyin Kafka ofset aralığını Spark ile okur. Kafka gecikme ve tekrar analizleri, sekiz alanı geçen mesajlar üzerinde çalışır. G10 normal akış, G12 Kafka kesintisi ve aynı checkpoint ile yeniden başlatma deneyidir. G11 satırları ayrı konular ve checkpoint’lerle üretilmiştir. %30 ve azami gecikme değerleri üretici ayarıdır. [Akış özeti kodu](../../is/akis_ozet.py) · [Watermark deneyi](../../kanit/watermark-deneyi.md) · [Kafka kesinti deneyi](../../kanit/kirilma-deneyi-kafka.md)

| Koşu | Kafka farkı ≥30 sn (mesaj) | Kafka farkı >120 sn (mesaj) | Watermark ile elenen satır, dedup / toplama | Yazılan sabit pencerelerde beklenen / sayılan olay | Kaçan olay |
|---|---:|---:|---:|---:|---:|
| G10 · normal akış | 324 | 0 | 0 / 0 | 20.432 / 20.432 | 0 (%0) |
| G12 · Kafka kesintisi ve yeniden başlatma | 257 | 0 | 0 / 0 | 10.405 / 10.405 | 0 (%0) |
| G11 · kart koşulu | 273 | 0 | 0 / 0 | 17.153 / 17.153 | 0 (%0) |
| G11 · %30 geç, en fazla 2 dk | 8.945 | 0 | 0 / 0 | 18.193 / 18.193 | 0 (%0) |
| G11 · %30 geç, en fazla 10 dk | 8.878 | 7.410 | 6.161 / 0 | 20.199 / 14.143 | 6.056 (%29,982) |

CSV anahtarı `z8_<deney>_<ölçüm>` biçimindedir. Yukarıdaki sırayla deney adları `g10`, `g12`, `w-kart`, `w-gec30` ve `w-gec30-10dk`. Ölçüm son ekleri sırasıyla `kafka_gec_30sn`, `kafka_gec_120sn_ustu`, `spark_watermark_dusen_dedup` / `spark_watermark_dusen_agg`, `sabit_pencere_beklenen` / `sabit_pencere_sayilan` ve `sabit_pencere_kacan` / `sabit_pencere_kacan_oran`. [Ölçüm CSV’si](../../kanit/olcumler.csv)

- **Senaryo karşılaştırması.** Kartta olayların **%1’inin** en fazla **2 dk** geç geleceği ve geç kaldığı için sayıma girmeyenlerin **%1** ile sınırlı olduğu yazıyor. `w-kart` ve `w-gec30` koşularında yazılmış sabit pencerelerde fark sıfır. Daha uzun gecikmeli `w-gec30-10dk` koşusunda aynı kapsamda **%29,982** eksik sayım ve kayan bir pencerede en çok **3.162 olay** fark var (`z8_w-gec30-10dk_sabit_pencere_kacan_oran`, `z8_w-gec30-10dk_kayan_pencere_max_fark`). Bu stres koşusu karttaki gecikme sınırının dışındadır. Sonuç, incelenen pencereler için geçerlidir. [Senaryo kartı](../../kanit/senaryo.txt) · [Watermark deneyi](../../kanit/watermark-deneyi.md)
- **Sayaçların kapsamı.** Kafka zaman farkı mesaj düzeyinde gecikmeyi ölçer. Spark watermark sayacı, `yavas_yol` sorgusunun günlüğünde olay zamanı sınırı nedeniyle elenen satırları sayar. Pencere farkı, yazılan pencerenin çıktısını toplu Kafka referansıyla karşılaştırır. Son pencereler üretici durunca kapanmamış olabilir. Kayan pencerelerde aynı olay birden fazla pencereye katkı verir. [Akış özeti kodu](../../is/akis_ozet.py)
- **Tekilleştirme ve toparlanma.** G12’de Kafka referansında **57** temiz tekrar, Spark ilerleme günlüğünde **51** elenen tekrar var (`z8_g12_kafka_tekrar`, `z8_g12_spark_tekrar_dusen`). Deney notu, kesinti anında yarım kalan ilerleme kaydını bu farkın nedeni olarak açıklıyor. Yazılmış kayan pencerelerde en büyük sayım farkı **0** (`z8_g12_kayan_pencere_max_fark`). Uzun geç verili G11 koşusunda da Kafka referansı **66**, Spark tekrar sayacı **52** (`z8_w-gec30-10dk_kafka_tekrar`, `z8_w-gec30-10dk_spark_tekrar_dusen`). Olay bazında eşleştirme kanıtı bekliyor. Yazılan pencerelerde görülen sonuçlar diğer koşulara genellenemez. [Kafka kesinti deneyi](../../kanit/kirilma-deneyi-kafka.md) · [Watermark deneyi](../../kanit/watermark-deneyi.md)

## 5. Kirli veri tablosu

### Önceki profiller (200 bin ham satır / 1.054 Kafka mesajı; tarihsel karşılaştırma)

| Kategori | Toplu ham örnek ve toplu iş durumu | İlk Kafka profili |
|---|---|---|
| Toplam kayıt | **200.000 satır** (`toplu_satir_sayisi`) | **1.054 mesaj** (`akis_mesaj_sayisi`) |
| Eksik alan içeren | **193 satır** (`toplu_kirli_eksik_alan`) | Bu eski profilde ayrı ölçüm yok |
| Açık null değer içeren | **182 satır** (`toplu_kirli_null_deger`) | Bu eski profilde ayrı ölçüm yok |
| Boş metin veya geçersiz değer | Bu eski profilde ayrı ölçüm yok | Bu eski profilde ayrı ölçüm yok |
| Toplam kirli | **375 satır**, eksik alan ya da null (`toplu_kirli_kayit`) | **5 mesaj**, eksik alan ya da null (`akis_kirli_kayit`) |
| Tekrar fazlası | **402 ham satır** (`toplu_tekrar_fazlasi`) | **4 ham mesaj** (`akis_tekrar_fazlasi`) |
| Karantina çıktısı | Bu eski profilde ayrı ölçüm yok; nihai koşu aşağıda. | Bu eski profilde ayrı ölçüm yok |
| Temizlik sonrası | Bu eski profilde ayrı ölçüm yok | Bu eski profilde ayrı ölçüm yok |
| Temizlik ve tekilleştirme sonrası | Bu eski profilde ayrı ölçüm yok | Bu eski profilde ayrı ölçüm yok |

Toplu `375` doğrudan ölçülen eksik alan ve null birleşimidir. Tekrar fazlası ham verinin tamamında sayılmıştır. Eski 200 binlik örnek için kirli kayıt ile tekrar kesişimi ve nihai filtre sonucu ölçülmemiştir. Bu nedenle ham toplamdan iki sayıyı birden çıkararak nihai kayıt sayısı elde edilmedi. [Kusur profili](../kusur_ornekleri.py) · [Ölçüm CSV’si](../../kanit/olcumler.csv)

### Nihai toplu koşu (3 milyon ham satır, 14 UTC gün)

| Aşama | Sonuç | Kaynak (`kanit/olcumler.csv`) |
|---|---:|---|
| Ham JSON | 3.000.000 | `z10_ham_satir` |
| Eksik alanlı | 3.036 | `z10_kirli_eksik_alan` |
| Açık null | 2.991 | `z10_kirli_null_deger` |
| Karantina | 6.027 | `z10_kirli_satir` |
| Geçerli, dedup öncesi (hesap) | 2.993.973 | ham − karantina; `hesaplar.csv` |
| Geçerli tekrar fazlası (aşama farkı) | 5.922 | `z10_tekrar_satir` |
| Temiz ve tekil Parquet | 2.988.051 | `z10_temiz_satir` |
| Boş metin / diğer geçersiz | Ölçülmedi | Ayrı kontrol yok |

Karantina `s3a://islenmis/log_kirli/` (kusurlu alan listesiyle); temiz kayıtlar sekiz alanla dedup sonrası `s3a://islenmis/log/` altında Zstd ve tarih bölümlemesiyle saklanır. İstek ve yol analizleri temiz Parquet'ten JOIN olmadan, kurum özeti IP boyut tablosuna inner JOIN ile üretilir. Dört sonuç CSV'sinin her biri 2.988.051 istek ve 202.923 hata toplamı verir; bu toplamsal uzlaşma birebir JOIN kimliği doğrulaması değildir. Eksik/null sayımları ham metin aramasıyla yapılır; bu kontrollü üretici biçimi dışındaki JSON için genel doğrulama yöntemi değildir. [Toplu iş](../../is/toplu_is.py) · [Hesaplar](../../kanit/hesaplar.csv)

| İleri akış koşusu | Kafka toplamı (mesaj) | Kafka kirli (mesaj) | Geçerli mesajlarda tekrar fazlası | Karantina (satır) | Kafka referansı, geçerli ve tekil olay |
|---|---:|---:|---:|---:|---:|
| `g10` | 36.065 | 78 | 65 | 78 | 35.922 |
| `g12` | 30.057 | 63 | 57 | 63 | 29.937 |
| `w-kart` | 30.060 | 63 | 60 | 63 | 29.937 |
| `w-gec30` | 30.064 | 54 | 64 | 54 | 29.946 |
| `w-gec30-10dk` | 30.066 | 52 | 66 | 52 | 29.948 |

İleri akış tablosundaki CSV son ekleri sırayla `kafka_mesaj`, `kafka_kirli`, `kafka_tekrar`, `akis_kirli` ve `kafka_temiz_tekil`. Anahtarlar bölüm 4’teki deney önekiyle oluşur. Kafka kirli sayısı, akışın ayrıştırma ve zaman dönüşümü sonrasındaki `isNotNull` filtresine göre alınmıştır. Akış koşularında eksik alan, açık null, boş metin ve diğer geçersiz değerlerin ayrı sayımı yapılmamıştır. Ara temizlik sayısı doğrudan ölçülmemiştir; hesaplar dosyasındaki kontrol toplamı kullanılabilir. Bu sayaç için CSV girdilerinden yapılan aritmetik kontrol bölüm 12’de. Son sütun Kafka’nın toplu okumasından elde edilen referanstır. Gerçek akış çıktısı pencerelerde toplulaştırıldığı için tekil olayların tamamını kapsayan ayrı işlem sonrası sayaç bekliyor. [Akış özeti kodu](../../is/akis_ozet.py) · [Ölçüm CSV’si](../../kanit/olcumler.csv)

## 6. Mevcut temizleme mekanizmaları

| Bileşen | Uygulanmış davranış | Kalite etkisi |
|---|---|---|
| Spark Batch · `is/toplu_is.py` | Açık sekiz alanlı şema, null kontrolü ve neden alanlı Parquet karantinası; geçerli satırlarda `dropDuplicates(ALANLAR)`, zaman dönüşümü ve yol normalleştirme; tarih bölümlü Zstd Parquet, dört CSV ve Delta özet tablosu. | Eksik/null ayıklanır; boş metin, hatalı tarih biçimi ve aralık kontrolü ayrıca tamamlanmış değildir. |
| Spark Streaming · `is/akis_log.py` | Kafka JSON’unu açık şemayla okur, olay zamanını dönüştürür, sekiz alanda `isNotNull` uygular. Geçerli kısımda olay zamanı watermark’ı ve sekiz alanlı tekilleştirme, kirli kısımda ayrı Parquet hedefi kullanır. Karantina ham içeriği, Kafka zamanı, bölüm ve ofseti içerir. | Eksik alan, açık null ve null üreten ayrıştırma sorunları aynı kalite kapısına düşebilir. Boş metin ve tipçe geçerli fakat aralık dışı değer için ayrı kural görünmüyor. Watermark gerisinde kalma, mevcut `kirli` hedefinden ayrı bir nedendir ve bu olayların ham kopyasının yan çıktısı tanımlı görünmüyor. |
| Profil ve değerlendirme · `analiz/kusur_ornekleri.py`, `is/akis_ozet.py` | Profil betiği ham JSON’da anahtarın yokluğu ile açık null’u ayırır ve birebir metin tekrarını sayar. Özet betiği ayrıştırılmış Kafka olaylarına akışın null filtresini uygular, sekiz alanda toplu tekilleştirir ve yazılan pencerelerle karşılaştırır. | Profil, toplu temizleme işi yerine geçmez. Özetin sonlu Kafka referansı, gerçek zamanlı watermark davranışını doğrudan taklit etmez. |

Toplu iş sonlu bir geçmiş veri kümesi üzerinde çalıştığı için akıştaki watermark sınırına ihtiyaç duymaz. İki hattın aynı tür zorunlu alan ihlallerini farklı ele alması, aynı veri kesitinde paydaları ve yol bazlı sonuçları değiştirebilir. Karşılaştırmalı sorgular için alan kurallarını eşitlemek, zaman nedeniyle ortaya çıkan akış farkını daha görünür kılar. [Toplu iş](../../is/toplu_is.py) · [Akış işi](../../is/akis_log.py) · [Kusur profili](../kusur_ornekleri.py) · [Akış özeti](../../is/akis_ozet.py)

## 7. Önerilen veri temizleme politikası

Aşağıdaki adımlar mevcut null kontrolü, karantina ve sekiz alanlı tekilleştirmeyi genişleten önerilerdir. Önerilerin tamamı uygulanmış değildir.

1. **Ayrıştırma ve doğrulama.** Ham içeriği ve kaynağını koruyarak açık şemayla oku. Mevcut kalite karşılaştırmaları için sekiz alanı ortak sözleşme olarak kullan. Ayrıştırma öncesinde alan yokluğu ve açık null’u, ayrıştırma sonrasında boş metni, tip hatasını ve alan kuralı ihlalini işaretle. Olay zamanını geçerli UTC zaman damgası, IP’yi geçerli adres biçimi, HTTP durumunu **100–599**, `bayt` ve `sure_ms` değerlerini sonlu ve negatif olmayan sayı olarak doğrula. Bu sınırlar önerilen doğrulama kurallarıdır. Bozuk zaman, IP veya durum koduna varsayılan değer atamak pencereyi, JOIN’i veya hata sayısını değiştirebilir.
2. **Karantina.** Geçersiz kaydı analitik akıştan ayır. Kayıt için birden fazla neden kodunu sakla. Toplu işte nesne anahtarı ve satır referansı, akışta konu, bölüm ve ofset gibi kaynak kimliğini kullan. Karantina toplamını kayıt başına bir kez say. Alan ve kusur bazındaki sayaçlarda aynı kayıt birden fazla kategoriye girebilir. Erişim ve ham içeriğin kullanımı bölüm 8’deki politikaya tabi olmalı.
3. **Tekilleştirme.** Geçerli kayıtları toplu ve akışta aynı olay kimliği sözleşmesiyle değerlendir. Üretimde kimliği kaynakta bir kez üret ve yeniden denemede aynı kimliği taşı. Mevcut veri için sekiz alanın eşitliği geçici kimliktir. Yol kalıbı gibi bilgi kaybettiren dönüşümleri tekilleştirme sonrasına bırak. Tekilleştirmeyi JOIN’den önce yap ve IP boyut tablosunda anahtarın tekilliğini kontrol et. Eşleşmeyen kayıtlar için ayrı sayaç tut.
4. **Geç veri.** Akışın kart koşullarındaki **2 dk** watermark’ını ölçümlü başlangıç ayarı olarak kullan. Geçerli fakat watermark dışında kalan olayları, geçersiz kayıt karantinasından bağımsız bir yol üzerinden arşivle veya Kafka ofsetlerinden yeniden işle. Daha geç olaylarla düzeltilen toplu sonuçları ayrı işaretle. Kesinleşen pencereyi yeniden yazma gerekirse deterministik pencere kimliğiyle çift sayımı önle. Toplu hatta olay zamanını kontrol edip kapanmış aralıklar üzerinde aynı kimlik sözleşmesiyle yeniden hesap yap.
5. **Kalite muhasebesi.** Koşu kimliği ve kaynak aralığıyla ham, karantina, geçerli, geçerli tekrar fazlası ve geçerli tekil sayaçlarını kaydet. Akışta bunlara watermark nedeniyle elenenler ve henüz kapanmamış pencereler eklenmeli. Aynı kapsamda `ham = karantina + geçerli`, `geçerli = geçerli tekrar fazlası + geçerli tekil` eşitlikleri Kafka’nın toplu referansında veya toplu hattın ara aşamalarında kontrol edilebilir. Akışın pencere toplamları ayrıca pencere bazında uzlaştırılmalı.

[Senaryo kartı](../../kanit/senaryo.txt) · [Watermark deneyi](../../kanit/watermark-deneyi.md)

## 8. KVKK ve IP adresi politikası

Projedeki IP’ler sentetik üreticinin oluşturduğu özel IPv4 adresleridir. Gerçek üretimde IP, zaman damgası, User-Agent ve istek yolu birlikte bir kişiyi belirlenebilir kılabilir. Veri sözlüğündeki IP notu bu riske işaret ediyor. 6698 sayılı Kanun’un 3 ve 4. maddelerinde belirlenebilirlik, amaçla bağlantılı ve ölçülü işleme ile gerekli süre kadar saklama ilkeleri yer alır. Kurumun anonimleştirme açıklaması, başka verilerle eşleştirme yoluyla ilişkilendirme ihtimalini de kapsar. Bu nedenle deterministik takma ad, anonim veri olarak kabul edilmemelidir. [Veri sözlüğü](../veri_sozlugu.md) · [KVKK, 2022/774 karar özeti, Kanun md. 3–4](https://www.kvkk.gov.tr/Icerik/7571/2022-774) · [KVKK, anonimleştirme açıklaması](https://www.kvkk.gov.tr/Icerik/2038/kisisel-verilerin-silinmesi-yok-edilmesi-veya-anonim-hale-getirilmesi)

| Seçenek | Bu projedeki analitik etkisi ve sınırlaması |
|---|---|
| Maskeleme | Görüntüleme sırasında son kısmı gizlemek açık adresi raporda göstermeyi önler. Kaynak adresin ve eşleşme yetkisinin altta kalması nedeniyle depolama riskini tek başına çözmez. |
| Kısaltma | Adresin bir önekini saklamak ağ bazlı özet sağlar. Aynı önekteki farklı adresleri birleştirerek IP boyut JOIN’ini, sıcak IP ölçümünü ve mevcut alan tabanlı tekilleştirmeyi bozabilir. |
| Anahtarlı takma adlandırma | Kanonik IP üzerinden gizli anahtarla deterministik HMAC, aynı kapsam ve anahtar sürümünde eşit adresleri eşleştirebilir. Kafka bölüm anahtarı, boyut JOIN’i, IP bazlı dağılım ve olay kimliği bulunana kadar tam alan tekilleştirme bu eşitliği kullanabilir. Adresler arasındaki sıklık çarpıklığı sürer. HMAC anahtarı erişimi, sürümü ve rotasyonu yönetilmeli. Kafka bölüm eşlemesi değişebileceğinden dağılım ve geçiş süresindeki sıra etkisi ölçülmeli. |
| Saklamama | Adres veya takma ad gerektirmeyen saat ve yol özetleri için uygun. Erken kaldırma IP bazlı JOIN’i ve dağılım analizini engeller. Kafka anahtarı ve olay kimliği için alternatifler gerekir. |

**Laboratuvar için ekip kararı.** S3 ham veride tam sentetik IP bölümleme ve JOIN için korunur. Kafka ve işlem katmanında aynı sentetik anahtar kullanılır. Elasticsearch `web-loglari` belgesinde son oktet sıfırlanmış `ip_maskeli` vardır (kod: `is/es_yukle.py`); Kibana ve raporda ham IP gösterilmez. Özetlerde IP tutulmaz. Karantina ham içeriği barındırabilir; erişimi kısıtlanmalıdır. Gerçek üretimde tam IP saklama gerekçesi, saklama süresi ve erişim yetkisi ayrıca belirlenmelidir. Maskeleme veya anahtarsız SHA-1 kimlik tek başına anonimleştirme güvencesi değildir. HMAC, eşitlik gereken kontrollü katmanlarda gelecekteki alternatif olup uygulanmış değildir.

**Delta ve zaman yolculuğu.** `kanit/delta-history.txt` ve `z7_surum{0,1}_satir` iki sürümde 2.988.051 satır gösterir. Sürüm 0'da 2.000, sürüm 1'de 1.976 farklı IP (`z7_surum{0,1}_farkli_ip`) vardır. Son oktet maskelense de eski sürüm dosyalarında tam IP erişilebilir. Gerçek kişisel veride eski sürüm, yedek ve saklama politikaları birlikte yönetilir; VACUUM ancak uygun saklama ve güvenli temizleme prosedürüyle ele alınır. Time travel deneyi ile kalıcı silme aynı değildir. 365 gün ham saklama senaryo gereksinimidir, hukuki dayanak değildir.

## 9. İki toplu analiz grafiği

Girdiler gerçek Spark Batch sonuçlarıdır: `analiz/sonuc_saatlik.csv` (`saat_tr,istek,hata_5xx,oran_5xx_yuzde`) ve `analiz/sonuc_5xx_yol.csv` (`yol_kalibi,istek,hata_5xx,oran_5xx_yuzde`). `sonuc_gun_saat.csv` ayrıca gün-saat kırılımını verir. 14 UTC günün Türkiye saatindeki sınırları kısmi yerel günler içerir; grafik günün saatlerine göre toplanan ham sayımları gösterir, günlük ortalama değildir. Yol kalıbı sondaki sayısal parçayı `/{n}` yapar. Kod `durum >= 500` kullanır; önerilen 500–599 doğrulaması henüz uygulanmış değildir.

![Saatlik trafik](grafikler/saatlik_trafik.png)

**Bulgu:** 22.00 (Türkiye saati), incelenen 14 günlük veri kesitinde 239.005 istekle en yoğun saat dilimidir.

![En çok 5xx üreten yollar](grafikler/5xx_yollar.png)

**Bulgu:** `/urun/{n}` 77.864 hata ile ilk sıradadır; 1.150.114 istekte hata oranı %6,77 olduğu için en yüksek hata oranına sahip yol olduğu sonucuna varılamaz.

**Hata patlaması (Bölüm 7.2 ile ortak bulgu):** 14 UTC günlük veri, Türkiye saatiyle 15 takvim gününe yayılır (336 gün-saat). 27 Kasım–10 Aralık arasındaki 14 yerel tarihin her birinde bir saat %28,719–33,333 5xx oranına ulaşır; diğer 322 saatte en yüksek oran %6,952'dir. 11 Aralık'ın üç saatlik kısmi gününde patlama yoktur. Patlama saati günden güne değişir. Örneğin 27 Kasım 05.00 TR: 430/1.368 (%31,433); 30 Kasım 05.00 TR: 446/1.338 (%33,333). Sabit saat kontrolü yerine sürekli akış uyarısını gerekçelendirir; uçtan uca uyarı teslim süresini kanıtlamaz. Kaynak: `analiz/sonuc_gun_saat.csv`, `rapor/07_toplu_hat.md` §7.2, `z5_patlama_saat_sayisi`, `z5_patlama_oran_min`, `z5_patlama_oran_max`, `z5_normal_saat_oran_max`; örnek oran hesapları `kanit/hesaplar.csv`.

Grafik betiği: `analiz/k3/grafikleri_uret.py`. Grafiklerin kaynağı sonuç CSV'leridir; sayımların türetimleri `kanit/hesaplar.csv` içindedir.

## 10. Eksik ölçümler ve ekip bağımlılıkları

- Toplu sonuçlar, temel kalite sayımları ve grafikler hazır. K1/K2 için ortak boş metin, geçersiz biçim ve aralık doğrulaması ile JOIN kimlik uzlaştırması ek iyileştirmedir.
- Akışta ayrı eksik/null/boş/geçersiz neden sayımları ve olay düzeyinde watermark/tekrar uzlaştırması bekliyor. Normal G10'da 36.065 mesaj, 78 kirli ve 65 temiz tekrar; Spark 65 tekrar elemiş (`z8_g10_spark_tekrar_dusen`).
- Gerçek üretim için erişim, saklama ve IP dönüşümü politikalarının uygulanması ayrıca doğrulanmalı.

## 11. Sonuç

Nihai toplu koşuda 3.000.000 satırdan 6.027 kirli kayıt ayrıldı, 5.922 geçerli tekrar elendi ve 2.988.051 satır kaldı. İki grafik gerçek Spark çıktısına dayanır. KVKK için sentetik tam IP yalnız gerekli işlem katmanlarında korunur, arama çıktısı maskeli ve rapor özetlidir. Akış deneyleri uzun gecikmenin yazılmış pencere doğruluğunu bozabildiğini gösterir; tam hat veri bütünlüğü tüm koşullar için kanıtlanmış değildir.

## 12. Ayrı hesap CSV’sindeki kontrol toplamları

Aşağıdaki değerler `matematiksel hesap` niteliğinde kontrol toplamlarıdır. Her satır aynı deneyin Kafka toplu okumasında, toplam mesajdan ayrıştırma sonrası kirli kabul edilen mesajların çıkarılmasıyla elde edilmiştir. Referansta temizlikten hemen sonraki aşamayı temsil eder. Tekilleştirme, watermark ve pencere kapanışı bu aşamadan sonradır. Doğrudan ara aşama ölçümü ekipçe kaydedilirse o kayıt kullanılabilir. Bu hesaplar `kanit/hesaplar.csv` dosyasındadır; ölçüm CSV’sine eklenmez.

| Önerilen `ne` anahtarı | Sonuç | Birim | Formül ve kaynak CSV anahtarları |
|---|---:|---|---|
| `z10_g10_kafka_temizlik_sonrasi_hesap` | 35.987 | mesaj | `z8_g10_kafka_mesaj` (36.065) − `z8_g10_kafka_kirli` (78) |
| `z10_g12_kafka_temizlik_sonrasi_hesap` | 29.994 | mesaj | `z8_g12_kafka_mesaj` (30.057) − `z8_g12_kafka_kirli` (63) |
| `z10_w-kart_kafka_temizlik_sonrasi_hesap` | 29.997 | mesaj | `z8_w-kart_kafka_mesaj` (30.060) − `z8_w-kart_kafka_kirli` (63) |
| `z10_w-gec30_kafka_temizlik_sonrasi_hesap` | 30.010 | mesaj | `z8_w-gec30_kafka_mesaj` (30.064) − `z8_w-gec30_kafka_kirli` (54) |
| `z10_w-gec30-10dk_kafka_temizlik_sonrasi_hesap` | 30.014 | mesaj | `z8_w-gec30-10dk_kafka_mesaj` (30.066) − `z8_w-gec30-10dk_kafka_kirli` (52) |

Nihai toplu temiz/tekil sayısı doğrudan K1 ölçümüdür; dedup öncesi geçerli sayı ve temiz payı ayrı hesap CSV’sindedir. [Ölçüm CSV’si](../../kanit/olcumler.csv)

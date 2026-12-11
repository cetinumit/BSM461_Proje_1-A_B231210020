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

Toplu iskelet, zaman filtresinden sonra DataFrame satırlarını tekilleştirir. Akış, zorunlu alanları geçen olayları sekiz alan üzerinden `dropDuplicatesWithinWatermark` ile işler. Üreticinin ağ yeniden denemelerinde kullandığı idempotent mod, uygulamanın bilerek ikinci kez yayınladığı kopyaları tekilleştirmez. Aynı IP ve yoldaki sonradan gerçekleşen başka bir HTTP isteği korunmalıdır. Öneri, üretimde yeniden denemelerde değişmeyen olay kimliği kullanmak, mevcut sentetik veri için olay zamanı dahil tam alan eşitliğini korumaktır. [Üretici](../../araclar/uretici.py) · [Toplu iş](../../is/toplu_is.py) · [Akış işi](../../is/akis_log.py)

### Kirli kayıtlar

Üreticinin `kirlet` fonksiyonu `olay_zamani` dışındaki bir alanı kaldırır veya `null` yapar. Örneğin olmayan `yol`, yol bazlı dağılımı, `null` olan `durum` ise 5xx hesabının sınıflandırmasını etkiler. Toplu profilde **193 eksik alanlı**, **182 null değerli** ve birleşimde **375 kirli satır** vardır (`toplu_kirli_eksik_alan`, `toplu_kirli_null_deger`, `toplu_kirli_kayit`). İlk akış profilinde **5 kirli mesaj** vardır (`akis_kirli_kayit`). Boş metin, hatalı biçim, tip ve değer aralığı ayrıca sayılmalıdır.

Toplu iskelet dönüştürülmüş zamanı boş olan satırları eler. Akış ayrıştırılmış sekiz alandan herhangi biri `null` olan mesajı `kirli` çıktısına ayırır. Öneri, eksik alan, açık `null`, boş metin, tip hatası ve değer aralığı için ortak doğrulama kuralları ve karantina nedenleri kullanmaktır. [Kusur profili](../kusur_ornekleri.py) · [Toplu iş](../../is/toplu_is.py) · [Akış işi](../../is/akis_log.py)

## 3. Toplu veri kalitesi ölçümleri

Kapsam, `s3://ham/log/` altındaki ham JSONL örneğidir. Veri sözlüğü, üretim girdisi olarak 9–10 Aralık 2026 UTC tarihli dosyaları belgeliyor. Ölçüm CSV’sindeki `toplu_satir_sayisi` sonucu **200.000 satır**. `analiz/kusur_ornekleri.py` tekrarları JSON satırının birebir metin eşitliğiyle, Z3 bölümlendirme deneyi ise ayrıştırılmış sekiz alanın eşitliğiyle ölçer. İki yöntem bu örnekte aynı tekrar fazlasını vermiştir (`toplu_tekrar_fazlasi` ve `z3_tekrar_fazlasi`). Toplu kirli kayıt payı **%0,188** (`toplu_kirli_orani`), tekrar fazlası payı **%0,201** (`toplu_tekrar_orani`). [Ölçüm CSV’si](../../kanit/olcumler.csv) · [Veri sözlüğü](../veri_sozlugu.md)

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

| Kategori | Toplu ham örnek ve toplu iş durumu | İlk Kafka profili |
|---|---|---|
| Toplam kayıt | **200.000 satır** (`toplu_satir_sayisi`) | **1.054 mesaj** (`akis_mesaj_sayisi`) |
| Eksik alan içeren | **193 satır** (`toplu_kirli_eksik_alan`) | Bekleyen ölçüm |
| Açık null değer içeren | **182 satır** (`toplu_kirli_null_deger`) | Bekleyen ölçüm |
| Boş metin veya geçersiz değer | Bekleyen ölçüm | Bekleyen ölçüm |
| Toplam kirli | **375 satır**, eksik alan ya da null (`toplu_kirli_kayit`) | **5 mesaj**, eksik alan ya da null (`akis_kirli_kayit`) |
| Tekrar fazlası | **402 ham satır** (`toplu_tekrar_fazlasi`) | **4 ham mesaj** (`akis_tekrar_fazlasi`) |
| Karantina çıktısı | Bekleyen ölçüm. Mevcut toplu işte ayrı çıktı tanımlı görünmüyor. | Bekleyen ölçüm |
| Temizlik sonrası | Bekleyen ölçüm | Bekleyen ölçüm |
| Temizlik ve tekilleştirme sonrası | Bekleyen ölçüm | Bekleyen ölçüm |

Toplu `375` doğrudan ölçülen eksik alan ve null birleşimidir. Tekrar fazlası ham verinin tamamında sayılmıştır. Kirli kayıt ile tekrar kesişimi ve nihai filtre sonucu bekliyor. Bu nedenle ham toplamdan iki sayıyı birden çıkararak nihai kayıt sayısı elde edilmedi. [Kusur profili](../kusur_ornekleri.py) · [Ölçüm CSV’si](../../kanit/olcumler.csv)

| İleri akış koşusu | Kafka toplamı (mesaj) | Kafka kirli (mesaj) | Geçerli mesajlarda tekrar fazlası | Karantina (satır) | Kafka referansı, geçerli ve tekil olay |
|---|---:|---:|---:|---:|---:|
| `g10` | 36.065 | 78 | 65 | 78 | 35.922 |
| `g12` | 30.057 | 63 | 57 | 63 | 29.937 |
| `w-kart` | 30.060 | 63 | 60 | 63 | 29.937 |
| `w-gec30` | 30.064 | 54 | 64 | 54 | 29.946 |
| `w-gec30-10dk` | 30.066 | 52 | 66 | 52 | 29.948 |

İleri akış tablosundaki CSV son ekleri sırayla `kafka_mesaj`, `kafka_kirli`, `kafka_tekrar`, `akis_kirli` ve `kafka_temiz_tekil`. Anahtarlar bölüm 4’teki deney önekiyle oluşur. Kafka kirli sayısı, akışın ayrıştırma ve zaman dönüşümü sonrasındaki `isNotNull` filtresine göre alınmıştır. Eksik alan, açık null, boş metin ve diğer geçersiz değerler için ayrı sayımlar bekliyor. Ara temizlik sayısının doğrudan kaydı bekliyor. Bu sayaç için CSV girdilerinden yapılan aritmetik kontrol bölüm 12’de. Son sütun Kafka’nın toplu okumasından elde edilen referanstır. Gerçek akış çıktısı pencerelerde toplulaştırıldığı için tekil olayların tamamını kapsayan ayrı işlem sonrası sayaç bekliyor. [Akış özeti kodu](../../is/akis_ozet.py) · [Ölçüm CSV’si](../../kanit/olcumler.csv)

## 6. Mevcut temizleme mekanizmaları

| Bileşen | Uygulanmış davranış | Kalite etkisi |
|---|---|---|
| Spark Batch · `is/toplu_is.py` | JSON şemasını çıkarır, `olay_zamani` alanını zaman damgasına çevirir, `tarih` türetir. `dropna(subset=["olay_zamani"])` ardından `dropDuplicates()` çalıştırır, Parquet ve Delta yazar. | Zaman alanı dolu diğer kirli satırlar kalabilir. Satır düzeyinde karantina, neden sayacı ve ölçülmüş aşama toplamları bekliyor. |
| Spark Streaming · `is/akis_log.py` | Kafka JSON’unu açık şemayla okur, olay zamanını dönüştürür, sekiz alanda `isNotNull` uygular. Geçerli kısımda olay zamanı watermark’ı ve sekiz alanlı tekilleştirme, kirli kısımda ayrı Parquet hedefi kullanır. Karantina ham içeriği, Kafka zamanı, bölüm ve ofseti içerir. | Eksik alan, açık null ve null üreten ayrıştırma sorunları aynı kalite kapısına düşebilir. Boş metin ve tipçe geçerli fakat aralık dışı değer için ayrı kural görünmüyor. Watermark gerisinde kalma, mevcut `kirli` hedefinden ayrı bir nedendir ve bu olayların ham kopyasının yan çıktısı tanımlı görünmüyor. |
| Profil ve değerlendirme · `analiz/kusur_ornekleri.py`, `is/akis_ozet.py` | Profil betiği ham JSON’da anahtarın yokluğu ile açık null’u ayırır ve birebir metin tekrarını sayar. Özet betiği ayrıştırılmış Kafka olaylarına akışın null filtresini uygular, sekiz alanda toplu tekilleştirir ve yazılan pencerelerle karşılaştırır. | Profil, toplu temizleme işi yerine geçmez. Özetin sonlu Kafka referansı, gerçek zamanlı watermark davranışını doğrudan taklit etmez. |

Toplu iş sonlu bir geçmiş veri kümesi üzerinde çalıştığı için akıştaki watermark sınırına ihtiyaç duymaz. İki hattın aynı tür zorunlu alan ihlallerini farklı ele alması, aynı veri kesitinde paydaları ve yol bazlı sonuçları değiştirebilir. Karşılaştırmalı sorgular için alan kurallarını eşitlemek, zaman nedeniyle ortaya çıkan akış farkını daha görünür kılar. [Toplu iş](../../is/toplu_is.py) · [Akış işi](../../is/akis_log.py) · [Kusur profili](../kusur_ornekleri.py) · [Akış özeti](../../is/akis_ozet.py)

## 7. Önerilen veri temizleme politikası

Aşağıdaki adımlar K1 ve K2’nin değerlendirmesi için öneridir. İncelenen kaynaklarda bunların tamamının uygulandığına dair kanıt bulunmuyor.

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

**Önerilen üretim kararı.** Tam adresin analitik kopyalarda yer almasını önle. Eşitlik gerektiren kontrollü katmanda ortak ve sürümlü HMAC dönüşümü kullan. Olay ve IP boyut tablosu aynı kanonik adres biçimi ve aynı anahtar sürümüyle dönüştürülmeli. Olay kimliği kullanılabiliyorsa tekrar tanımı IP politikasından bağımsızlaştırılır. Çıktılarda IP bazında kimlik yerine gerekli toplulaştırmaları kullan. URL’deki sorgu parametreleri ve kimlik taşıyan yol parçaları da yayın öncesinde değerlendirilmelidir.

| Katman | Önerilen IP işlemi |
|---|---|
| Ham veri | Girişte amaç için gereken alanları belirle ve erişimi sınırlı, şifreli arşiv kullan. Tam adresini saklamak için gerekçe ve dayanak doğrulanırsa tam adresi yalnızca bu kontrollü kopyada tut. |
| İşlem katmanı ve Kafka | Geçerli IP’nin takma adını olay ve boyut eşleşmesinde kullan. Üretimde Kafka mesaj anahtarı geçişi ölçülerek yeni anahtara bağlanmalı. Mesaj gövdesi, ara veri, checkpoint ve günlükler için de aynı minimizasyonu uygula. Anahtarı veriden ve Git deposundan ayrı yönet. |
| Karantina | Varsayılan inceleme kaydında neden, ofset veya nesne referansı ve mümkünse takma ad bulunsun. Düzeltme için ham içerik gerekirse sınırlı erişimli saklama alanı ve süre tanımla. |
| Elasticsearch | Saat, yol kalıbı, durum sınıfı ve gerekliyse geniş ağ/kurum kategorisi gibi özet alanları indeksle. Tam IP ve kalıcı IP takma adını bu iki analiz sorusunun indeksine taşıma. |
| Kibana | Toplu özetleri göster. Dışa aktarımlarda ham IP, IP takma adı ve seyrek grupların dolaylı açığa çıkma riskini değerlendir. |
| Rapor ve sunum | IP’ler yerine sayım, oran, yol kalıbı ve dağılım gibi toplu sonuçları kullan. Şema örneği gerekirse sentetik veya maskeli örnek seç. |

**Saklama ve mevcut durum.** **365 gün**, karttaki ham veri saklama gereksinimidir. Bu süre tek başına tam IP, analitik kopya, karantina veya indeks için saklama dayanağı oluşturmaz. Üretimde ham olayın ilk biçimini koruma yükümlülüğü ve tam adres gerekliliği ayrıca doğrulanmalı. Tam IP gerekmiyorsa ham veri sözleşmesine toplama anında minimize edilmiş olay dahil edilebilir. Mevcut kodda sentetik IP, Kafka anahtarında ve JSON gövdesinde bulunuyor, IP boyut tablosu aynı alanı kullanıyor, akış karantinası ham gövdeyi koruyor. Önerilen HMAC, maskeleme ve katman bazlı saklama politikalarının uygulanmış olduğuna ilişkin kanıt bulunmuyor. [Senaryo kartı](../../kanit/senaryo.txt) · [Üretici](../../araclar/uretici.py) · [Akış işi](../../is/akis_log.py)

## 9. İki toplu analiz grafiğinin tasarımı

İncelenen çalışma ağacında iki toplu sorunun nihai sonuç veri dosyası veya bunları yazan tamamlanmış toplu sorgu bulunamadı. `toplu_is.py` IP bazında örnek sayım yapıyor. `bolumleme_olcum.py` ham ve tekil verideki yol sıralamasını konsola yazıyor ve tüm yol kümesinin temizlenmiş nihai çıktısını vermiyor. Kafka pencere özetleri kendi akış deneylerine ait. Grafikler ve altlarındaki bulgu cümleleri gerçek K1 çıktısını bekliyor. [Toplu iş](../../is/toplu_is.py) · [Bölümleme ölçüm kodu](../../is/bolumleme_olcum.py) · [Ölçüm CSV’si](../../kanit/olcumler.csv)

| Tasarım | Saatlere göre trafik yoğunluğu | En çok 5xx üreten yollar |
|---|---|---|
| K1’den girdi sütunları | `saat_baslangici_utc` (timestamp), `olay_sayisi` (int64). Kaynak aralığı, tam gün/saat kapsaması ve uygulanan filtre bilgisi. | `yol_grubu` (string), `hata_5xx_sayisi` (int64). `yol_grubu` alanının normalleştirme kuralı ve kaynak zaman aralığı. |
| Filtre ve gruplama | Kaliteyi geçen tekil olaylar. Olay zamanını raporda `Europe/Istanbul` ile yerel saate dönüştür. Tam günleri günün saati bazında topla. Kapsandığı bilinen boş saatler sıfır, eksik girdi bulunan saatler eksik veri olarak gösterilir. | Aynı temiz ve tekil veri. `500 ≤ durum ≤ 599` filtresi. Onaylı yol veya yol kalıbına göre sayıp azalan sıralama, eşitlikte yol adına göre sıralama. İlk **10** kategori önerilen gösterim sınırıdır. |
| Grafik türü ve sayım | Sıralı saatler üzerinde çizgi grafik. X ekseni yerel saat, Y ekseni istek sayısı. Etiket ve açıklamada veri aralığı ile zaman dilimi. | Yatay çubuk grafik. X ekseni 5xx kayıt sayısı, Y ekseni yol veya kalıp. Yolun toplam istek sayısı, hata oranı da raporlanacaksa ayrı bir girdi. |
| Çıktı | K1’den şemalı Parquet veya UTF-8 CSV özet. Sonraki aşamada rapor için PNG veya SVG ve ölçüme bağlanan bir cümlelik bulgu. | K1’den şemalı Parquet veya UTF-8 CSV özet. Sonraki aşamada rapor için PNG veya SVG ve ölçüme bağlanan bir cümlelik bulgu. |

K1 ile tarih aralığı, kısmi günlerin muamelesi, yol gruplama kuralı ve JOIN’in satır sayısına etkisi teyit edilmeli. Hata yolu grafiği 5xx **sayısını** yanıtlar. İstek hacmi yüksek bir yolda hatanın çok görünmesi, tek başına o yolun hata oranının yüksek olduğunu göstermez.

## 10. Eksik ölçümler ve ekip bağımlılıkları

| Sorumlu | Bekleyen girdi |
|---|---|
| K1 · toplu kalite | Nihai çalışma kümesi ve temizlik kuralları. Boş/geçersiz alan sayıları, kirli–tekrar kesişimi veya sıralı aşama sayaçları, karantina, temizlik sonrası ve tekilleştirme sonrası sonuç. IP boyut eşleşmeyen anahtar sayısı ve JOIN öncesi/sonrası satır kontrolü. |
| K1 · grafik girdisi | Nihai saatlik trafik ve 5xx yol özetleri. Çıktı yolu, tarih kapsamı, zaman dilimi ve yol normalleştirme kuralı. Raporda kullanılacak sayısal bulgular için CSV’ye dayanak olacak kayıtlar. |
| K2 · akış kalitesi | Koşu bazında eksik alan, açık null, boş metin ve biçim/aralık ihlali ayrımı. Tekilleştirme ve watermark sayaçlarını olay kimliği ya da ofset düzeyinde uzlaştırma, kapanmamış pencereleri ayrı izleme. |
| K1, K2 ve K3 · IP politikası | Eşitlik anahtarının uygulanacağı katmanlar, saklama ve erişim kararları. Uygulanırsa token bazlı bölüm dengesinin, JOIN kapsamının ve tekilleştirmenin yeniden ölçümü. |

## 11. Sonuç

Toplu kalite profili ve akış deneyleri, kusurların hangi veride ve hangi yöntemle sayıldığını ortaya koyuyor. G11’de azami gecikmenin büyüdüğü stres koşusu, yazılmış pencerelerdeki sayım kaybının akış sonuçlarını etkileyebildiğini gösteriyor. K3 raporunda tam temizleme sonrasındaki toplu sayımlar, IP politikasının uygulama kanıtı ve iki grafiğin ölçümlü bulguları henüz bekliyor. Kalite kararının doğrulanması için K1 ve K2’nin aynı kusur sözleşmesini ve kaynak aralığına bağlı aşama sayaçlarını kullanması önerilir.

## 12. Ortak CSV'ye aktarılması gereken değerler (varsa)

Aşağıdaki değerler `matematiksel hesap` niteliğinde kontrol toplamlarıdır. Her satır aynı deneyin Kafka toplu okumasında, toplam mesajdan ayrıştırma sonrası kirli kabul edilen mesajların çıkarılmasıyla elde edilmiştir. Referansta temizlikten hemen sonraki aşamayı temsil eder. Tekilleştirme, watermark ve pencere kapanışı bu aşamadan sonradır. Doğrudan ara aşama ölçümü ekipçe kaydedilirse o kayıt kullanılabilir. Bu hesaplar rapora alınacaksa yöntem ve kaynak anahtarlarıyla birlikte `hesaplanmış` olarak eklenmelidir.

| Önerilen `ne` anahtarı | Sonuç | Birim | Formül ve kaynak CSV anahtarları |
|---|---:|---|---|
| `z10_g10_kafka_temizlik_sonrasi_hesap` | 35.987 | mesaj | `z8_g10_kafka_mesaj` (36.065) − `z8_g10_kafka_kirli` (78) |
| `z10_g12_kafka_temizlik_sonrasi_hesap` | 29.994 | mesaj | `z8_g12_kafka_mesaj` (30.057) − `z8_g12_kafka_kirli` (63) |
| `z10_w-kart_kafka_temizlik_sonrasi_hesap` | 29.997 | mesaj | `z8_w-kart_kafka_mesaj` (30.060) − `z8_w-kart_kafka_kirli` (63) |
| `z10_w-gec30_kafka_temizlik_sonrasi_hesap` | 30.010 | mesaj | `z8_w-gec30_kafka_mesaj` (30.064) − `z8_w-gec30_kafka_kirli` (54) |
| `z10_w-gec30-10dk_kafka_temizlik_sonrasi_hesap` | 30.014 | mesaj | `z8_w-gec30-10dk_kafka_mesaj` (30.066) − `z8_w-gec30-10dk_kafka_kirli` (52) |

Toplu hattın nihai temiz veya tekil sayısı için aktarılabilir bir hesap yok. Bu değerler K1’in ölçümüne bağlıdır. [Ölçüm CSV’si](../../kanit/olcumler.csv)

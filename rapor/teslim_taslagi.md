# Web sunucu log analizi ve gösterge paneli

**BSM 461 · Büyük Veriye Giriş**

**Rapor taslağı · teslim etiketi bekleniyor**

| Alan | Bilgi |
|---|---|
| Grup ve şube | B231210020 · 1-A (1. öğretim A) |
| Şablon | Şablon 1 · Web sunucu log analizi ve pano |
| Ekip | Alpcan Ekşi (B231210020), Ümit Çetin (B231210070), Hüseyin Yığcı (B231210088) |
| Senaryo | E-ticaret sitesi. Ortalama 300 istek/s, tepe çarpanı 4. |
| Akış hedefi | Cevap en geç 600 sn. Olayların %1’i en fazla 2 dk geç gelir, geç veri kaybı üst sınırı %1. |
| Saklama ve sorgu | Ham veri 365 gün. Servis sorgusu p99 ≤ 200 ms. |
| Depo | [GitHub · BSM461_Proje_1-A_B231210020](https://github.com/cetinumit/BSM461_Proje_1-A_B231210020) |
| Teslim commit’i | **[teslim etiketi oluşturulduktan sonra git rev-parse teslim çıktısı]** |

Kaynaklar. Ekip bilgileri için *Big Data Proje Roadmapi (v2)*, kapak. [Senaryo kartı](../kanit/senaryo.txt)


# 2. Özet

Bir e-ticaret sitesinin web isteklerini iki yoldan işleyen bir log sistemi kurduk. **Akış hattı** (Kafka, Spark Structured Streaming) sorunları dakikalar içinde fark ediyor. **Toplu hat** (S3, Spark, Delta Lake) 14 günlük, 3.000.000 satırlık geçmişi analiz ediyor. Sonuçlar Elasticsearch'te aranabiliyor, Kibana panosunda görülüyor.

**Tablo 2.1. Dört sorumuz ve cevapları**

| | Soru | Cevap |
|---|---|---|
| Akış 1 | Son 5 dakikada 5xx hata oranı eşiği aştı mı? | Eşik %20. Senaryo koşusunda pencere başlangıcından Spark yazımına en çok 480 sn ölçüldü. Uyarının kullanıcıya ulaşma süresi ölçülmedi. |
| Akış 2 | Ortalama yanıt süresi en yüksek yol hangisi? | `/sepet`. Geçmiş veride de 5 dakikalık pencerelerin %95,1'inde en yavaş yol. |
| Toplu 1 | Trafik günün saatine göre nasıl değişiyor? | En yoğun saat 22.00, en sakin saat 03.00. Aradaki fark yaklaşık 13 kat. |
| Toplu 2 | En çok 5xx hatasını hangi yollar üretiyor? | `/urun/{n}`, ama yalnızca en çok kullanılan yol olduğu için. Hata oranı bütün yollarda birbirine yakın. |

**En önemli üç bulgu**

1. **Hatalar her gün bir saatte patlıyor.** 14 UTC günün her birinde bir saat 5xx oranı %28,7 ile %33,3 arasına çıkıyor, kalan 322 saatte %7'yi geçmiyor. Saat her gün değiştiği için sabit saatli kontrol yetmez, sürekli uyarı gerekir (7. bölüm).
2. **Sepet sayfası yavaş.** `/sepet` ortalama 229,5 ms'de yanıt veriyor; yolların ortancası 49,1 ms, yani 4,7 kat fark var. İkinci sırada 137,5 ms ile `/api/arama` geliyor `[z8_yavas_yol_*]`.
3. **Yarıda kalan bir yazma veriyi sessizce eksiltebiliyor.** İşi yazarken öldürdüğümüzde düz Parquet'te verinin yalnızca %12,5'i kaldı ve Spark hata vermedi. Delta Lake'te hiçbir satır kaybolmadı (5. bölüm).

# 3. Mimari şema ve garanti tablosu (Z0)

Web istekleri üreticiden iki yola ayrılır. **Akış hattı** olayları Kafka üzerinden Spark Structured Streaming'e taşır ve dakikalar içinde sonuç verir. **Toplu hat** ham JSON'u S3'te biriktirir, Spark ile temizleyip özetler. Akış özetleri Elasticsearch'e doğrudan, toplu sonuçlar CSV dosyalarından bir Python yükleyiciyle yazılır; Kibana ikisini de gösterir.

![Şekil 3.1 — Sadeleştirilmiş laboratuvar mimarisi](../analiz/k3/grafikler/mimari_sade.png)

**Şekil 3.1.** Doldurulmuş omurga şeması, ürün ve sürümleriyle. S3 ile akış işlemcisi arasındaki çift yönlü ok checkpoint'i gösterir. Ayrıntılı şema Ek B'dedir.

**Tablo 3.1. Garanti tablosu** (17 bağlantının ayrıntısı Ek B'de)

| Bağlantı | Kaç kopya? Bizde → üretimde | Sıra garantisi var mı? | Ağ bölünürse ne olur? |
|---|---|---|---|
| Kaynak → üretici | Yalnızca bellekte | Üretim sırası | Aynı süreç, ağ yok. Süreç ölürse gönderilmeyen olay kaybolur |
| Üretici → Kafka | 1 → 3 | Yalnızca bölüm içinde (aynı IP) | Onay gelmez, üretici bekleyip yeniden dener |
| Üretici → S3 (ham) | 1 → en az 3 | Dosya içinde | Yazma başarısız olur, üretim yeniden çalıştırılır |
| Kafka → Spark akış | 1 → 3 | Bölüm içinde | Okuma durur, iş checkpoint'ten devam eder |
| Spark akış → S3 | 1 → en az 3 | Pencereye göre | Bitmeyen yığın yeniden işlenir |
| Spark toplu → Delta | 1 → en az 3 | Sürüm sırası | Bitmeyen yazma okuyucuya görünmez |
| Spark → Elasticsearch | 1 → 2 | Yok, belge kimliğiyle yazılır | Yazma hata verir, pano eski kalır |
| Elasticsearch → Kibana | 1 → 2 | Yok | Pano veri gösteremez ya da eski kalır |

**Kitin sadeleştirmeleri.** Her şey tek bilgisayarda çalışıyor: tek Kafka düğümü, tek S3 düğümü, Elasticsearch'te kopya yok, şifre ve TLS kapalı. Üretimde üç Kafka düğümü (`min.insync.replicas=2`), çoğaltmalı nesne deposu, Elasticsearch kopyası, TLS ve erişim kontrolü gerekir. Kafka'dan gelen ham olayları 365 gün saklayan bir arşiv de kurulmalıdır.

**Tutarlılık kararı.** Üretimde Kafka yazma yolunda PC/EC hedefliyoruz: ağ bölünürse yeterli kopyaya yazılamayan olay kabul edilmez, bölünme yokken de dayanıklılık için biraz gecikme ödenir (6. bölüm). Panoda birkaç saniyelik eski veriye izin veriyoruz, yani Elasticsearch tarafı PA/EL'ye yakın. Tek kopyalı laboratuvarda bunları ölçmedik. Bütün hat için uçtan uca "tam bir kez" iddiamız da yok (8. bölüm).

Kaynak: `docker-compose.yml`, `spark-defaults.conf`, `araclar/uretici.py`, `is/toplu_is.py`, `is/akis_log.py`, `is/es_yukle.py`, `is/es_mapping.json`, `is/es_toplu_yukle.py`, `kanit/kirilma-deneyi-s3.log`, `kanit/kafka-konu.txt`; ayrıntılı ok bazlı açıklama: `analiz/k3/z0_mimari_ve_garantiler.md`.

# 4. Ölçek ve eşik kararı (Z1)

Senaryo kartında ortalama 300 istek/s, tepe çarpanı 4, ham saklama 365 gün, akış cevabı en geç 600 sn ve servis sorgusu p99 en fazla 200 ms'dir. 200 binlik ham profilde olay başına 179 bayt ölçülmüştür (`toplu_ort_olay_boyutu`). Bir istek bir olay varsayımıyla günlük olay sayısı = 300 × 86.400 = 25,92 milyon; günlük hacim = olay sayısı × 179 / 10⁹ = 4,64 GB. 365 günlük hacim 1,69 TB'dir (ondalık birimler, tek ham kopya; indeks, replika ve protokol ek yükü hariç).

**Tablo 4.1.** Ölçek tahminleri (matematiksel hesap).

| Ölçek | Ortalama / tepe (olay/s) | Günlük olay | Günlük ham (GB) | 365 gün ham (TB) |
|---|---:|---:|---:|---:|
| 1× | 300 / 1.200 | 25,92 milyon | 4,64 | 1,69 |
| 10× | 3.000 / 12.000 | 259,2 milyon | 46,40 | 16,93 |
| 100× | 30.000 / 120.000 | 2,592 milyar | 463,97 | 169,35 |

**Karar:** H01 ders notu s. 11, Bölüm 7 tablosuna göre günlük 4,64 GB tek makineyle işlenebilir hacimdedir. Yıllık 1,69 TB güçlü sunucuda da tutulabilir; dayanıklılık ve sürekli büyüme için işlemden bağımsız dağıtık nesne deposu seçilir. 10× ölçekte günlük disk tabanlı tarama mümkün, arşiv için dağıtık depo gereklidir; 100× ölçekte sürekli akış ve arşiv dağıtık işlem/depolama gerektirir. Saklama ortalama hıza, işlem kapasitesi tepe 1.200 olay/s ve toparlanma yüküne göre planlanır.

3 milyon ham satırdaki biçim deneyinde JSON 540 MB, Zstd Parquet 39 MB (ölçülen boyut oranı 13,86 kat; `z2_json_parquet_zstd_oran`). Oran sabit varsayılırsa analitik kopya 0,335 GB/gün ve 0,122 TB/yıl olur; ham saklamanın yerine geçmez. Kafka tek bölüm tüketim medyanı 52.843,4 mesaj/s (`z8_kapasite_tuketici`) yalnız bileşen ölçümüdür; ilk tıkanması beklenen bileşen Spark Structured Streaming’dir: pencere/tekilleştirme state’i, shuffle ve checkpoint yazımı tek makinede kaynak paylaşır. S3 I/O bu baskıyı artırabilir. Deneyimiz bunu doğruladı: senaryo tepesine çok yakın yükü (1.180 olay/s) kaldıran hatta, tepenin yaklaşık 9 katında (10.854 olay/s) ilk çöken parça belleği dolan Spark oldu (11. bölüm, Deney 6). Kafka durdurma deneyinde pencere başlangıcından Spark yazımına 690 sn ölçülmüş ve 600 sn bütçesi aşılmıştır (`z8_g12_gecikme_baslangic_max`); uçtan uca uyarı teslimi ölçülmemiştir. 365 günlük arşiv doğrulanmadı.

Hacim ve ölçek türetimleri ölçüm değil matematiksel hesaptır; `kanit/hesaplar.csv` içinde ayrı tutulur.

Kaynaklar: `kanit/senaryo.txt`, `kanit/olcumler.csv`, `kanit/hesaplar.csv`, BSM 461 Büyük Veriye Giriş, Hafta 1 Ders Notu (H01-ders-notu.pdf), s. 11/32, Bölüm 7, “Tek Makine 2026’da Nereye Kadar Gider?”; ayrıntı: `analiz/k3/z1_olcek.md`.

# 5. Depolama: biçim, nesne deposu, tablo biçimi (Z2, Z4, Z7)

> Sayıların kaynağı `kanit/olcumler.csv`; köşeli parantez ölçüm adıdır.
> Kod: `is/bicim_olcum.py`, `is/dosya_duzeni.py`, `is/delta_deneyi.py`.
> Veri: grup B231210020'un 14 günlük toplu verisi, 3.000.000 satır. Süreler beşer çalıştırmanın ortalamasıdır; ısınma turu sayılmadı, çalışma sırası her turda karıştırıldı.

## 5.1 Dosya biçimi (Z2): JSON mu, Parquet mi?

Aynı 3.000.000 satırı, temizlik yapmadan, JSON'dan üç ayrı sıkıştırmayla Parquet'e çevirdik. Satırlar aynı olduğu için fark yalnızca biçimden geliyor.

**Tablo 5.1. Biçim ve kodek karşılaştırması**

| Biçim | Boyut | JSON'a göre | 5xx sorgusu (2 sütun) | Tamamını okuma (8 sütun) |
|---|---:|---:|---:|---:|
| JSON | 540,0 MB | 1 kat | 0,593 sn | 0,889 sn |
| Parquet + snappy | 53,1 MB | 10,16 kat küçük | 0,135 sn | 0,155 sn |
| **Parquet + zstd** | **39,0 MB** | **13,86 kat küçük** | **0,110 sn** | **0,162 sn** |
| Parquet + gzip | 38,7 MB | 13,97 kat küçük | 0,120 sn | 0,170 sn |

Ölçüm adları: `z2_parquet_*_boyut`, `z2_sorgu_*_sure`, `z2_tam_okuma_*_sure`.

**Parquet neden bu kadar küçük?** JSON alan adlarını (`"olay_zamani":` gibi) her satırda yeniden yazar. Parquet sütun sütun saklar: aynı türden değerler yan yana gelir, `GET` ya da `200` gibi sık tekrarlayan değerler kısa kodlara çevrilir.

**Neden hızlı?** Sorgu yalnızca `durum` ve `yol` sütunlarını istiyor. Parquet'te yalnızca bu ikisi okunuyor, JSON'da her satırın tamamı çözülüyor. Sorgu yaklaşık 5,4 kat hızlandı. Sütun budama ve filtre itmenin kanıtı 7.4'te.

**Karar: Parquet + zstd.**

- **snappy'ye göre** %27 daha küçük. Okuma süreleri birbirine çok yakın, tek tek çalıştırmalar iç içe geçiyor; yani küçülmenin ölçülebilir bir okuma bedeli yok.
- **gzip'e göre** 0,3 MB büyük. Bu fark yüzde 1'in altında, okuma süresinde de gzip'in bir üstünlüğü yok.

**Alternatif:** Avro satır tabanlıdır, kaydın tamamının okunduğu kuyruklarda uygundur. Bizim sorgular az sayıda sütun okuduğu için sütun tabanlı biçim doğru seçim. ORC de olurdu, ama Delta Lake Parquet üzerine kurulu.

## 5.2 Nesne deposu ve dosya düzeni (Z4)

**Tablo 5.2. S3'teki düzen**

| Yer | İçerik |
|---|---|
| `ham/log/tarih=…/` | Ham JSON, günde bir dosya |
| `ham/boyut/log/` | `ip_bilgisi.csv` |
| `islenmis/log/tarih=…/` | Temiz Parquet (zstd) |
| `islenmis/log_kirli/` | Karantinaya alınan kayıtlar |
| `tablolar/log/` | Olayların Delta tablosu |
| `tablolar/log_saatlik/`, `log_5xx_yol/`, … | Toplu soruların sonuçları (Delta) |

### Neden `tarih=…/`?

1. **Veri günlük geliyor.** Yeni gün yeni klasör demek, eskilere dokunulmuyor.
2. **Saklama süresi 365 gün.** Süresi dolan gün tek klasör olarak silinebiliyor.
3. **Tarihle süzülen sorgu diğer günleri hiç açmıyor.** Tek günlük sorgu, klasörle 0,041 sn `[z4_tek_gun_klasorle_sure]`, aynı satırları klasörsüz aramayla 0,140 sn `[z4_tek_gun_klasorsuz_sure]` sürdü: 3,4 kat fark. Planda `PartitionFilters: tarih = 2026-12-10` görünüyor (`kanit/explain-3.txt`).

`ip` ya da `yol` ile klasörlemek 2.000 ve 1.000'den fazla klasör, yani binlerce küçük dosya üretirdi. 6. bölümde `tarih`'in paralel işlem için kötü bir anahtar olduğunu ölçtük. Bu bir çelişki değil: orada soru yükün dengeli dağılması, burada gereksiz dosyayı açmamak.

### Küçük dosya problemi

İlk düzende 8 shuffle bölümünün her biri 14 güne ayrı dosya yazdı: 8 × 14 = 112 dosya. Yazmadan önce `repartition("tarih")` ekleyerek günde tek dosyaya indirdik. İki ölçümde de kodek zstd.

**Tablo 5.3. Dosya birleştirme: önce ve sonra**

| | Önce | Sonra | Kazanç |
|---|---:|---:|---:|
| Dosya sayısı | 112 | **14** | 8 kat az |
| Ortalama dosya | 0,607 MB | **4,336 MB** | |
| Toplam boyut | 68,0 MB | **60,7 MB** | %11 küçük |
| Klasörü listeleme | 0,035 sn | **0,008 sn** | 4,4 kat hızlı |
| Sorgu | 0,338 sn | **0,149 sn** | 2,3 kat hızlı |

Her dosya ayrı bir listeleme, açma ve meta veri okuma isteği demek. Dosya büyüdükçe sıkıştırma da daha iyi çalışıyor. (Buradaki 60,7 MB, Tablo 5.1'deki 39,0 MB ile karşılaştırılmamalı; temiz veride fazladan `zaman` ve `yol_kalibi` sütunları var.)

**Bedeli:** Bir günü tek görev yazdığı için yazma daha az paralel. Gerçek ölçekte günlük Parquet yaklaşık 0,335 GB olur (4. bölüm, hesap). Orada günü tek dosya yerine 128 MB civarında birkaç dosyaya bölerdik.

### HDFS yerine nesne deposu: bedeli ne?

Nesne deposu ucuz ve sınırsıza yakın büyüyor, işlem gücünden bağımsız ölçekleniyor. Karşılığında iki şey kaybediyoruz:

- **Listeleme pahalı.** Klasör diye bir şey yok, yalnızca uzun anahtar adları var. Listeleme ağ isteğiyle yapılıyor, Tablo 5.3'teki fark bunun bedeli.
- **Atomik yeniden adlandırma yok.** HDFS'te bir klasörün adını değiştirmek tek ve bölünmez bir işlem. S3'te bu, her dosyayı tek tek kopyalayıp eskisini silmek demek. İş bu sırada ölürse **yarısı taşınmış** bir klasör kalıyor. Bunun ne kadar tehlikeli olduğunu 5.3'te ölçtük.

## 5.3 Tablo biçimi (Z7): Delta Lake

### İki sürüm ve zaman yolculuğu

Temiz veriyi Delta tablosu olarak yazdık (sürüm 0). Sonra KVKK için IP'lerin son bölümünü sıfırlayan bir `UPDATE` çalıştırdık (sürüm 1).

**Şekil 5.1. `DESCRIBE HISTORY` ve `versionAsOf` çıktısı** (`kanit/delta-history.txt`)

```
sürüm 0 · WRITE  · 2.988.051 satır · 14 dosya
sürüm 1 · UPDATE · 2.988.051 satır · 14 dosya eklendi, 14 dosya geçersiz sayıldı

aynı olay, sürüm 0:  ip=10.19.44.112   yol=/api/stok/436
aynı olay, sürüm 1:  ip=10.19.44.0     yol=/api/stok/436
```

Farklı IP sayısı 2.000'den 1.976'ya indi `[z7_surum0_farkli_ip, z7_surum1_farkli_ip]`: aynı alt ağdaki bazı adresler maskelenince birleşti. JOIN tam IP istediği için maskelemeden önce yapılıyor.

**Dikkat:** Zaman yolculuğu KVKK açısından çift yönlü. Maskesiz IP'ler sürüm 0'ın dosyalarında hâlâ duruyor. Kalıcı silmek için saklama süresinden sonra `VACUUM` gerekir.

### Atomik yazma deneyi: iş yarıda ölürse ne olur?

2.988.051 satırlık sağlam verinin üstüne yazma başlattık ve iş sürerken `kill -9` ile öldürdük.

**Tablo 5.4. Yarıda kesilen yazmadan sonra okunan satır** (`kanit/atomik-yazma-deneyi.txt`)

| Biçim | İş ne zaman öldü? | Önce | Sonra | Ne gördük? |
|---|---|---:|---:|---|
| **Delta** | Yeni dosyalar yazılırken | 2.988.051 | **2.988.051** | Sürüm değişmedi, 10 sahipsiz dosya okuyucuya görünmüyor |
| Parquet | Geçici klasöre yazılırken | 2.988.051 | **okunamadı** | `UNABLE_TO_INFER_SCHEMA`: eski veri silinmiş, yenisi gelmemiş |
| Parquet | Dosyalar yerine taşınırken | 2.988.051 | **373.506** | **Hiç hata yok**, verinin %12,5'i var |

Ölçüm adları: `z7_kesme_*`. Okunamayan durum ölçüm dosyasında 0 olarak kayıtlı.

**En tehlikelisi son satır.** 112 dosyanın 14'ü taşınmışken iş öldü. Spark hata vermedi, klasörde ne varsa onu saydı. Bu klasörden rapor çıkaran biri trafiğin sekizde birini görür ve yanlış olduğunu fark etmez.

**Delta neden bozulmadı?** Yeni dosyaları yazıyor ama eskileri silmiyor. Hangi dosyaların geçerli olduğu `_delta_log` klasöründeki günlükte yazıyor ve bu kayıt en son, tek bir dosya olarak ekleniyor. İş ondan önce ölürse tablo eski sürümde kalıyor.

**Tablo biçimi olmasaydı** bu hatayı yaşardık: yarıda kalan her gece işi, ertesi sabah sessizce eksik rapor demek olurdu. Akış hattı da aynı nedenle tam bir kez yazma için atomik bir hedefe ihtiyaç duyuyor (8. bölüm).

**Bedeli:** `UPDATE` bütün satırlara dokunduğu için 14 dosyanın hepsi yeniden yazıldı ve eskileri de yer kaplıyor. Ayrıca Delta'nın S3'teki varsayılan ayarı aynı tabloya tek bir Spark sürücüsünden yazmaya göre kurulu; birden çok yazıcı için ek ayar gerekir. **Alternatif:** Apache Iceberg de aynı güvenceyi verir ve daha çok motorla çalışır. Kitte hazır olduğu ve tek motorumuz Spark olduğu için Delta'yı seçtik.

# 6. Bölümleme, çoğaltma ve tutarlılık (Z3)

> Bütün sayılar `kanit/olcumler.csv`'den. Hangi satırdan geldiği köşeli parantezde: `[z3_ip_en_buyuk_pay]`.
> Komutlar: `docker compose exec spark spark-submit is/bolumleme_olcum.py` (iki kez çalıştırıldı, çıktılar aynı),
> `docker compose exec araclar python analiz/kafka_bolum_dagilimi.py`. Veri: grup B231210020'un 2 günlük toplu verisi,
> 200.000 satır `[z3_toplam_satir]`. Bölümleme ölçümlerinin hepsi bu ilk veriyle yapıldı; toplu hat (5. ve 7. bölüm) 14 günlük
> 3.000.000 satırla çalışıyor. IP çarpıklığı orada da aynı: en büyük IP'nin payı %17,46 `[z3_3m_ip_en_buyuk_pay]` (burada %17,39), farklı IP 2.000 `[z3_3m_ip_farkli_deger]`
> (`analiz/ip_payi_3m.py`).

## 6.1 Bölüm anahtarı adayları ve sıcak nokta

Her aday için iki sayı ölçtük:

- **en büyük anahtarın payı:** tek bir anahtar değerinin toplam satırlardaki payı.
- **en dolu bölüm ÷ ortalama:** satırlar anahtara göre 8 bölüme hash'lenince (Spark `repartition(8, anahtar)` ile aynı formül) en dolu bölümün ortalamaya oranı. 1,0 = mükemmel denge.

**Tablo 6.1 — Bölüm anahtarı adayları (8 bölüm, 200.000 satır)**

| Aday anahtar | Farklı değer | En büyük anahtarın payı | En dolu ÷ ortalama | Boş bölüm |
|---|---|---|---|---|
| `ip` | 2.000 | %17,39 | 2,224 | 0 |
| `yol` | 1.011 | %5,22 | 1,658 | 0 |
| `saat` (UTC) | 24 | %8,01 | 1,908 | 1 |
| `tarih` | 2 | %50,0 | 4,0 | 6 |
| `ip` + tuz (8) | 13.548 | %2,23 | 1,352 | 0 |

**Sıcak nokta var.** Tek bir IP (10.124.113.62) olayların %17,39'unu üretiyor. En sık 10 IP'nin payı %46,43 `[toplu_ilk10_ip_payi]`. Bu IP'lerin hepsi `ip_bilgisi.csv`'de `veri-merkezi` (bkz. `analiz/veri_sozlugu.md` §3.1). Bunlar insan kullanıcı değil, bot ya da tarayıcı. `ip` anahtarıyla 8 bölümde en dolu bölüm ortalamanın 2,2 katı. Paralel bir işte bu bölümü işleyen görev, diğerlerinin iki katı sürer.

**Çözüm: tuzlama (önce / sonra).** Anahtar `ip + "#" + tuz` yapıldı. Tuz 0–7, satırın kendi alanlarının hash'inden üretiliyor, yani her çalıştırmada aynı. En büyük anahtarın payı %17,39'dan %2,23'e, en dolu ÷ ortalama 2,224'ten 1,352'ye indi. Bedeli: aynı IP'nin satırları 8 parçaya dağılıyor. IP başına bir toplama (ör. IP başına istek sayısı) iki aşamalı yapılmalı: önce `ip+tuz`'a göre kısmi toplam, sonra `ip`'ye göre birleştirme.

`tarih` aday olarak kötü. Toplu veride yalnızca 2 gün var, 8 bölümün 6'sı boş kalıyor. Ama tarih, S3'teki **dosya düzeni** (Parquet `partitionBy("tarih")`, 5. bölümdeki dosya düzeni kararı) için doğru anahtar. Sorgular tarih aralığıyla süzülür ve bölüm budama (partition pruning) çalışır. Paralel işlem dengesi ile dosya düzeni ayrı kararlar.

## 6.2 Kafka konusunun bölümlenmesi

Üretici mesaj anahtarı olarak `ip` kullanıyor (`araclar/uretici.py:294`) ve üreticiyi değiştirmedik. Üretici confluent_kafka (librdkafka) kullandığı için bölüm `crc32(ip) % bölüm_sayısı` ile seçiliyor. Önce Java istemcisinin murmur2 formülünü varsaydık: eski konudaki 1.054 mesajın yalnız 278'i tuttu. crc32 ile 3.007 mesajın 3.007'si tuttu `[z8_bolumleyici_dogrulama]`.

**Tablo 6.2 — Bölüm sayısına göre Kafka'daki dengesizlik (crc32(ip) % n, 200.000 toplu olayın ip'leri)**

| Bölüm sayısı | 1 | 3 | 6 | 8 | 12 |
|---|---|---|---|---|---|
| En dolu ÷ ortalama | 1,000 | 1,174 | 1,418 | 1,798 | 2,501 |

**Karar: 6 bölüm.**

- **Aktarım hızı için 1 bölüm yeterdi.** Tek bölümlü konuda üretici 132.918,8 kayıt/s `[z8_kapasite_uretici_acks_all]`, tüketici 52.843,4 mesaj/s `[z8_kapasite_tuketici]` ölçtük. Senaryo kartının tepe yükü 1.200 olay/s. Bu yüzden bölüm sayısını belirleyen şey kapasite değil, **paralellik ↔ dengesizlik ödünleşimi**.
- **Neden çok bölüm değil?** Bir IP her zaman tek bölüme düşer. En sık IP'nin payı %17,4 olduğu için bölüm sayısı 1/0,174 ≈ 5,7'yi geçince o bölüm ortalamanın üstünde kalmak zorunda. 8 ve 12 bölüm dengesizliği 1,80 ve 2,50'ye çıkarıyor.
- **Neden 3 değil?** 3 bölüm daha dengeli (1,174), ama Spark Kafka kaynağı her yığında bölüm başına bir görev açar. 3 bölümle en fazla 3 paralel görev olur. 6 bölüm paralelliği ikiye katlıyor, dengesizlik 1,42'de kalıyor.
- Gerçek akışta (60 sn, 3.007 mesaj) ölçülen dengesizlik **1,409** `[z8_akis_bolum_en_dolu_ort]`, öngörüyle (1,418) tutarlı.
- **Neden "ileride büyür" diye fazla açmadık?** Bölüm sayısı sonradan azaltılamaz. Artırılırsa ip → bölüm eşlemesi değişir ve aynı ip'nin sırası geçiş anında bozulur.

## 6.3 Çoğaltma düzeni

**Tablo 6.3 — Kitte ve üretimde kopya sayısı**

| Bileşen | Kitte | Üretimde olması gereken | Neden |
|---|---|---|---|
| Kafka | 1 broker, `replication.factor=1` | 3 broker, RF 3, `min.insync.replicas=2`, üretici `acks=all` | Bir broker ölünce veri ve erişim gitmesin. Kafka durdurma deneyinde tek broker durunca akış işi 60 sn'de çöktü (bkz. 11. bölüm) |
| S3 (SeaweedFS) | 1 düğüm, çoğaltma yok (`replicaPlacement:000`) | En az 3 kopya ya da silme kodlaması (erasure coding) | Ham veri 365 gün saklanacak (senaryo kartı). Disk kaybı = veri kaybı |
| Spark | `local[*]`, sürücü ve yürütücü aynı süreçte | Küme (3+ yürütücü), işler denetleyici altında | Durumun kalıcılığı checkpoint'te (S3) olduğu için yürütücü kaybı yeniden hesaplanabilir. Asıl risk sürücünün tek olması |
| Elasticsearch | 1 düğüm, 0 replika | 3 düğüm, 1 replika | Arama/pano okumaları düğüm kaybında sürsün |

`acks=all` bu kitte bir şey kazandırmıyor: RF 1'de ISR'de tek kopya var. Ölçümde de fark yok: acks=1 medyan 120.772,9 `[z8_kapasite_uretici_acks_1]`, acks=all medyan 132.918,8 kayıt/s. Fark koşular arası oynamanın (77.760,5 – 153.256,7) içinde. acks=all'ın dayanıklılık kazancı ancak RF 3 + `min.insync.replicas=2` ile ortaya çıkar.

## 6.4 Tutarlılık: C mi A mı? PACELC

- **Ağ bölünmesinde (P) seçimimiz C (tutarlılık).** Kafka'da `acks=all` + `min.insync.replicas=2` ile, yeterli kopyaya ulaşamayan bölüme yazma **reddedilir** (`NotEnoughReplicas`). Üretici bekler ya da yeniden dener (Kafka durdurma deneyinde üretici mesajları kuyrukta tuttu). Bu bölünmede yazma kullanılamaz (A'dan ödün), ama onaylanan bir olay sonradan kaybolmaz. Gerekçe: senaryo kartında kayıp sınırı %1 ve 5xx uyarısı yanlış sayıma dayanmamalı. Kısa bir kesintide uyarının gecikmesi (Kafka durdurma deneyinde 690 sn), yanlış sonuçtan iyidir.
- **Bölünme yokken (E) seçimimiz L (gecikme) değil C.** `acks=all` her yazmada bütün ISR'yi bekler. Bunun gecikme bedelini üretimde ödemeyi kabul ediyoruz.
- **PACELC sınıfı: PC/EC** (Kafka'nın `acks=all`, `min.insync.replicas=2` ayarıyla).
- **Elasticsearch tarafı (pano/arama) daha gevşek: PA/EL'ye yakın.** Replika ve near-real-time arama (1 sn refresh), panonun birkaç saniye eski veri göstermesine izin veriyor.

## 6.5 İdempotentlik: bir olay iki kez gelirse

Üretici olayların %0,2'sini bilerek iki kez gönderiyor. Log şablonunda olay kimliği yok. Bu yüzden tekilleştirme anahtarı **8 alanın tamamı**, `olay_zamani` dahil.

**Tablo 6.4 — Tekrarların sonuca etkisi (toplu veri)**

| | Tekilleştirmesiz | Tekilleştirmeli (8 alan) |
|---|---|---|
| Satır | 200.000 | 199.598 (402 tekrar) |
| 5xx sayısı | 13.209 | 13.176 |
| 5xx oranı | %6,6045 | %6,6013 |
| En çok 5xx üreten yol | /static/logo.png 720 | /static/logo.png 716 |

- **Toplu tarafta:** Oran ve sıralama neredeyse değişmiyor. Ama mutlak sayılar değişiyor (33 fazladan 5xx). Sayım ya da faturalama gibi bir soruda bu fark hata olurdu.
- **Akışta:** `dropDuplicatesWithinWatermark(8 alan)` kullanılıyor. İlk akış koşusunda (kart koşulu, 12 dk) Kafka'daki 65 tekrarın 65'i düşürüldü `[z8_g10_kafka_tekrar]`, `[z8_g10_spark_tekrar_dusen]`.
- **Zayıflık:** Aynı milisaniyede bütün alanları aynı olan iki gerçek istek tek sayılır. Gerçek sistemde üretici her isteğe bir `istek_id` (UUID) eklemeli ve tekilleştirme ona göre yapılmalı.

# 7. Toplu hat (Z5)

> Sayıların kaynağı `kanit/olcumler.csv`; köşeli parantez ölçüm adıdır.
> Kod: `is/toplu_is.py`. Veri: grup B231210020'un 14 günlük toplu verisi, 3.000.000 satır `[z10_ham_satir]`.

## 7.1 Ne yaptık, neden böyle yaptık?

**Şekil 7.1. Toplu hattın adımları**

```
S3 ham JSON (3.000.000 satır)
                     │
                     ▼
şemayla oku ──► kusurlu mu? ──evet──► karantina (Parquet)
                     │ hayır
                     ▼
8 alana göre tekrarları ayıkla ──► temiz Parquet (zstd, tarih=…/)
                     │ 2.988.051 satır
                     ▼
ip_bilgisi ile JOIN ──► toplulaştır ──► Delta tablosu + CSV
```

- **Şemayı elle verdik.** Spark'a bıraksaydık sütun tiplerini bulmak için bütün JSON'u bir kez fazladan okurdu.
- **Kusurlu kayıtları silmedik, karantinaya ayırdık.** Silseydik neyin neden dışarıda kaldığını sonradan gösteremezdik. Her kaydın hangi alanının bozuk olduğu da yazılıyor (`s3a://islenmis/log_kirli/`). Sayımlar 10. bölümde.
- **Tekrarları 8 alanın tamamına göre ayıkladık.** Log kaydında olay kimliği yok. Daha az alan kullansak farklı iki isteği aynı sanabilirdik.
- **Yolları kalıba çevirdik.** `/urun/17` ve `/urun/342` ayrı sayılsaydı ürün sayfaları yüzlerce küçük satıra bölünür, sıralamada görünmezdi.

Okuma, temizleme ve yazma 11,5 sn sürdü `[z5_temizle_yaz_suresi]`.

**Neden Spark?** Bu deneydeki 540 MB'lık veri `[z2_json_boyut]` tek makinede DuckDB ya da pandas ile de işlenirdi. Spark'ı, senaryodaki bir yıllık ham veri için (4. bölüm) aynı kodun kümede de çalışabilmesi nedeniyle seçtik.

## 7.2 İki toplu soru ve cevapları

**Soru 1: Trafik günün saatine göre nasıl değişiyor?** En yoğun saat 22.00 (239.005 istek), en sakin saat 03.00 (18.423 istek). Aradaki fark yaklaşık 13 kat `[z5_s1_en_yogun_saat_istek, z5_s1_en_sakin_saat_istek]`. Saatler Türkiye saatidir; kayıtlar UTC olduğu için çevirmeseydik bütün desen 3 saat kayardı. Grafik: Şekil 10.1.

**Soru 2: En çok 5xx hatasını hangi yollar üretiyor?** İlk sırada 77.864 hatayla `/urun/{n}` var `[z5_s2_urun_5xx]`. Ama bu yol bozuk değil, en çok kullanılan yol: isteklerin %38,49'unu, hataların %38,37'sini alıyor. Hata oranı bütün yollarda %6,72 ile %6,86 arasında. Grafik: Şekil 10.2.

**JOIN: Hata oranı kurum türüne göre değişiyor mu?** Hayır.

**Tablo 7.1. Kurum türüne göre 5xx oranı** (`analiz/sonuc_5xx_kurum.csv`)

| Kurum türü | İstek | 5xx | 5xx oranı |
|---|---:|---:|---:|
| mobil | 342.311 | 23.372 | %6,83 |
| veri-merkezi | 1.537.744 | 104.590 | %6,80 |
| ev | 825.809 | 55.965 | %6,78 |
| kurumsal | 282.187 | 18.996 | %6,73 |

**Asıl bulgu: hatalar yolda ya da kaynakta değil, zamanda toplanıyor.** Gün ve saat kırılımında (`analiz/sonuc_gun_saat.csv`) 14 günün her birinde tam bir saat 5xx oranı %28,7 ile %33,3 arasına çıkıyor. Kalan 322 saatin hiçbiri %7'yi geçmiyor `[z5_patlama_*, z5_normal_saat_oran_max]`. Patlama saati günden güne değişiyor. Bu yüzden sabit saatli bir kontrol işe yaramaz, 8. bölümdeki sürekli uyarı gerekir.

## 7.3 Map, shuffle, reduce

JOIN'li sorgu üç aşamada çalışıyor:

1. **Map:** Parquet dosyaları paralel okunur, her görev kendi satırlarını kurum türüne göre ön-sayar.
2. **Shuffle:** Ara sayılar kurum türüne göre aynı yere toplanır.
3. **Reduce:** Aynı türün ara sayıları birleştirilip oran hesaplanır.

Shuffle kaçınılmaz, çünkü aynı kurum türünün satırları farklı dosyalarda duruyor ve doğru toplam için bir araya gelmeleri gerekiyor. Ön-sayım sayesinde 3 milyon satır değil, yalnızca birkaç ara sayı taşınıyor: bu aşamada yazılan shuffle verisi 3,0 KiB `[z5_ui_broadcast_shuffle_write]`.

## 7.4 `explain()` çıktısı ne söylüyor?

Seçtiğimiz planın kısaltılmış hâli aşağıda, tamamı `kanit/explain-1.txt` içinde. Plan aşağıdan yukarı okunur.

```
Sort (13)
+- Exchange (12)           rangepartitioning(oran_5xx_yuzde DESC, 8)
   +- HashAggregate (11)   son toplam
      +- Exchange (10)     hashpartitioning(kurum_turu, 8)
         +- HashAggregate (9)        ön-sayım (partial_count)
            +- BroadcastHashJoin (7)
               :- Scan parquet (1)       ReadSchema: ip, durum
               +- BroadcastExchange (6)
                  +- Scan csv (4)        ReadSchema: ip, kurum_turu
```

**Tablo 7.2. Plandaki her Exchange neden var?**

| Düğüm | Neden var? |
|---|---|
| BroadcastExchange (6) | Küçük IP tablosu bütün görevlere kopyalanır. Bu bir shuffle değildir, büyük log tablosu yerinden oynamaz. |
| Exchange (10) | `groupBy(kurum_turu)`: aynı türün ara sayıları aynı görevde toplanmalı. |
| Exchange (12) | `orderBy`: bütün sonucu sıralamak için değerler aralıklara bölünür. |

**JOIN stratejisi:** BroadcastHashJoin. IP tablosu 42,4 KiB `[z5_ui_ip_tablosu_boyut]`, Spark'ın broadcast sınırı olan 10 MB'ın çok altında.

**Sütun budama (ReadSchema):** Temiz tablodaki 10 sütundan yalnızca 2'si okunuyor. JSON'da her satırın tamamını okumak gerekirdi.

**Aşağı itilen filtre (PushedFilters):** Yalnızca 5xx satırlarını sayan ikinci sorguda planda `GreaterThanOrEqual(durum,500)` görünüyor, yani filtre Parquet okuyucusuna itilmiş. Bizim veride bunun kazancı sınırlı: 5xx kayıtları bütün güne dağıldığı için hiç 5xx içermeyen, atlanabilecek blok az. Asıl kazanç sütun budamadan geliyor.

## 7.5 Performans kararı: broadcast JOIN

Aynı sorguyu iki stratejiyle beşer kez çalıştırdık. İlk turu ısınma sayıp ölçüme katmadık, sonra ikisini sırayla çalıştırdık ki koşullar eşit olsun. Sort-merge'ü `spark.sql.autoBroadcastJoinThreshold=-1` ile zorladık (plan: `kanit/explain-2.txt`).

**Tablo 7.3. JOIN stratejisi: önce ve sonra** (tek bilgisayar, 10 çekirdek, 2.988.051 satır)

| | Önce: sort-merge | Sonra: broadcast |
|---|---:|---:|
| Ortalama süre (5 çalıştırma) | 0,522 sn | **0,349 sn** |
| En kısa – en uzun | 0,482 – 0,585 sn | 0,312 – 0,434 sn |
| Shuffle sayısı (plandaki Exchange) | 4 | **2** |
| Okuma aşamasının yazdığı shuffle | 20,9 MiB | **3,0 KiB** |

**Karar: broadcast.** Sorgu yaklaşık %33 hızlandı. En yavaş broadcast çalıştırması bile en hızlı sort-merge'den kısa, yani fark tutarlı.

**Neden hızlı?** Sort-merge'de iki tablo da IP'ye göre yeniden dağıtılıp sıralanıyor, bu da fazladan iki Exchange ve iki Sort demek. Broadcast'te 3 milyon satır yerinde kalıyor, yalnızca 2.000 satırlık tablo kopyalanıyor. İkinci kazanç: trafiğin büyük kısmını birkaç IP ürettiği için (6. bölüm) IP'ye göre dağıtım çarpık olurdu, broadcast bu dağıtımı hiç yapmıyor.

**Ne zaman yanlış olur?** IP tablosu büyürse. Broadcast tabloyu her çalışanın belleğine koyar, milyonlarca IP'de bellek taşabilir. O noktada Spark 10 MB sınırını aşınca sort-merge'e kendiliğinden döner, biz de IP çarpıklığı için 6. bölümdeki tuzlamayı uygulardık.

**Ölçümün sınırı:** Süreler, temiz verinin dosya birleştirmeden önceki düzeninde (5. bölüm) alındı. İki strateji de aynı dosyaları okuduğu için karşılaştırma geçerli. Tek makinede shuffle ağdan geçmiyor, gerçek bir kümede farkın büyümesini bekleriz.

![Şekil 7.2 — Spark UI aşama listesi](../kanit/spark-ui-asamalar.png)

**Şekil 7.2.** Spark UI. Aynı okuma aşaması sort-merge ile 20,9 MiB (aşama 284), broadcast ile 3,0 KiB (aşama 276) shuffle yazıyor. Görev süreleri dengeli: medyan ve en uzun görev 0,2 sn. Ayrıntısı Ek C’de.

# 8. Akış hattı (Z8)

> Sayılar `kanit/olcumler.csv`'den; ölçüm adları, tam tablolar ve zaman çizelgeleri **Ek A**'da (`rapor/ek_akis_deneyleri.md`).
> Koşu adları (es1, w-kart, r1 …) kanıt dosyalarının adlarıdır; ilk geçtikleri yerde açıklanır.
> Kod: `is/akis_log.py`, `is/akis_ozet.py`, `analiz/akis_deneyi.sh`, `analiz/kirilma_kafka.sh`.

## 8.1 İki akış sorusu ve pencereler

**Şekil 8.1 — Akış hattı**

```
Üretici ──► Kafka web-loglari (6 bölüm, anahtar ip) ──► Spark akış işi

JSON çöz ──► kirli mi? ──evet──► kirli/ (Parquet)
                 │ hayır
                 ▼
watermark 2 dk + 8 alana göre tekrar ayıklama
 ├─ Akış 1: kayan pencere 5 dk / 1 dk ──► 5xx oranı ≥ 0,20 ise uyarı
 │      ──► hata_orani/ (Parquet) ve Elasticsearch akis-5xx
 └─ Akış 2: sabit pencere 5 dk, yol kalıbı ──► en yavaş yol
        ──► yavas_yol/ (Parquet) ve Elasticsearch akis-yavas-yol
```

| Soru | Pencere | Neden |
|---|---|---|
| **Akış 1:** Son 5 dakikada 5xx oranı eşiği aştı mı? | **Kayan**, 5 dk, 1 dk kayma | Soru her dakika yeniden soruluyor. Sabit pencere bir patlamayı ikiye bölüp ikisinde de eşiğin altında gösterebilir. Kayan pencere patlamayı en geç 1 dk sonra kapatır. |
| **Akış 2:** Pencerede ortalama yanıt süresi en yüksek yol? | **Sabit**, 5 dk, yol kalıbına göre (`/urun/123` → `/urun/{n}`) | Bir sıralama sorusu. Örtüşen pencereler aynı yavaşlığı 5 kez raporlar. Kalıp olmadan tek istekli bir ürün sayfası "en yavaş" çıkar. |

**Akış 2'nin cevabı: `/sepet`.** On akış koşusunun yazdığı 19 pencerenin 15'i dolu; bu 15 pencerenin hepsinde en yavaş yol `/sepet` (ortalama 199,2–250,2 ms). Kalan 4'ü, kazanan yolda en çok 24 olay olan kenar pencereler (üretici başlarken ya da geç veri atılırken oluşuyor). 14 günlük toplu veri aynı cevabı veriyor: `/sepet` ortalaması 229,5 ms, yolların ortancası 49,1 ms (~4,7 kat), 5 dk pencerelerin %95,1'inde en yavaş yol `/sepet`.

**Eşik 0,20.** İki günlük erken örnekteki 2.874 adet 5 dk pencerede 5xx oranı p50 0,0574, p95 0,1045, p99 0,7596.

- **p99 eşik olamaz.** Eşik hesabında kullandığımız iki günde (12-09, 12-10) patlama 05:00–05:20 UTC'deydi; 14 günlük veride patlama her gün bir saat sürüyor ama saati değişiyor (7.2). Bu iki günde patlama pencerelerin %1'inden fazlasını kaplıyor, bu yüzden p99 patlamanın **içine** düşüyor. p99'u eşik almak, patlamanın büyük kısmında susmak demek.
- **0,20 ≈ 2 × p95.** Aşan 51 pencerenin 48'i patlama. Kalan 3'ü gece düşük hacimli (52–59 olay) pencereler.

**Canlı akışta uyarı (gerçek eşik).** Sonuçları Elasticsearch'e de yazan koşuda (es1) 281 olaylık bir pencere (0,2456), ikinci yeniden başlatma deneyinde (r2) 2 olaylık bir pencere (0,5) uyarı verdi. İkisinin oranı da Kafka'nın tamamından hesaplananla aynı, yani yanlış uyarı değiller. Ama ikisi de üretici başlarken oluşan kenar pencereler. Gerçek sistemde "pencerede en az N olay" koşulu gerekir.

Patlamanın saati önceden bilinemediği için gerçek eşiğin büyük patlamada çalıştığını canlı gösteremedik. Düşük eşikli gösterim `kanit/uyari-gosterimi.md`'de, **gösterim amaçlı**.

## 8.2 Konu tasarımı ve sıralama

Konu 6 bölümlü, anahtar `ip` (gerekçe 6.2: kapasite için 1 bölüm yeterdi, 6 paralellik ile dengesizlik arasındaki ödünleşimden geliyor).

- **Sıralama nerede geçerli:** aynı IP'nin olayları için bölüm içinde, gönderildiği sırada.
- **Nerede geçerli değil:**
    - Farklı IP'ler arasında.
    - Bölüm sayısı değişirse.
    - **Olay zamanına göre hiçbir yerde.**

İki soru da olay zamanı penceresinde toplama yapıyor, bu yüzden sıralama yerine watermark gerekiyor.

## 8.3 Üretici: acks=all + idempotent

- **Ne sağlıyor:**
    - `acks=all`: mesaj bütün eşzamanlı kopyalara (ISR) yazılmadan onaylanmaz.
    - Idempotent üretici: yeniden denenen mesaj bölümde ikinci kez yazılmaz, bölüm içi sıra korunur.
- **Bedeli:** üretimde en yavaş ISR kopyasını beklemek. Bu kitte ölçülemedi: tek kopyada acks=all ile acks=1 arasındaki fark (132.918,8 ve 120.772,9 kayıt/s) koşular arası oynamanın içinde.
- **Doğru seçim mi:** Evet. Kafka durdurma deneyinde (11. bölüm) Kafka 61 sn kapalıyken üretici hiçbir mesajı kaybetmedi ve çift yazmadı. Kafka'daki fazla 57 mesaj, üreticinin bilerek gönderdiği tekrarlar. Kartın %1 kayıp sınırı, birkaç ms'den önemli.

## 8.4 Watermark: 2 dk

**Kart koşulları:** olayların %1'i en fazla 2 dk geç gelir, kayıp en fazla %1, uyarı en geç 600 sn.

Seçilen 2 dk watermark, kart koşusunda yazılan pencerelerde sıfır fark verdi. Kart koşulundaki koşuda (w-kart) kaçan 0, pencere başlangıcından Spark yazımına en uzun süre 480 sn.

**Tablo 8.1 — Geç veri deneyi (her koşu 30.000 olay, watermark 2 dk)**

| Koşu | Geç oranı / en çok gecikme | >2 dk geç gelen | Kaçan (yazılan pencerelerde) | Pencere başlangıcından Spark yazımına en uzun süre |
|---|---|---|---|---|
| w-kart | %1 / 2 dk (kart) | 0 | 0 | 480 sn |
| w-gec30 | %30 / 2 dk | 0 | 0 | 480 sn |
| w-gec30-10dk | %30 / 10 dk | 7.410 | 6.056 (%29,98) | 900 sn |

- **Kaybı belirleyen oran değil, gecikme.**
- **10 dk gecikmede iki hedef çelişiyor:**
    - Watermark 2 dk kalırsa kayıp %30 olur ve 5xx oranı 0,0418'e kadar kayar.
    - 10 dk'lık watermark ile olay→cevap ≈ 960 sn olur (hesap, ölçülmedi). Bu, 600 sn sınırının üstünde.
- Kart dışı bu durumda **gecikmeden yana** seçtik: geç gelen uyarı işe yaramaz. Atılan olaylar toplu hatta sayılır.

## 8.5 Teslim garantisi

| Halka | Mekanizma | Garanti |
|---|---|---|
| Üretici → Kafka | `acks=all` + idempotent üretici | Bölüm içinde yeniden denemede çift yazmaz |
| Kafka → Spark | Ofsetler ve durum checkpoint'te. Commit edilmemiş yığın aynı aralıkla yeniden işlenir | En az bir kez okuma |
| Spark → S3 (`hata_orani`, `kirli`) | Parquet hedefinin `_spark_metadata` commit günlüğü. Yeniden işlenen yığın ikinci kez eklenmez | Tam bir kez (okuyucu `_spark_metadata`'yı kullanırsa) |
| Spark → S3 (`yavas_yol`) | foreachBatch, `batch_id=N` klasörüne overwrite | Tam bir kez (idempotent yazma) |
| Spark → Elasticsearch | `_id = deney\|pencere`, ayrı sorgu ve ayrı checkpoint | Idempotent yazma, **deneyle doğrulanmadı** |
| Mantıksal tekrar | `dropDuplicatesWithinWatermark(8 alan)` | Watermark içinde tek sayılır |

**Teslim garantisinin kapsamı:** S3'teki pencere sonuçlarında tam bir kez gösterdik (yeniden başlatma deneyleri r1, r2 ve Kafka durdurma deneyi); Elasticsearch dahil bütün hat için bu iddiayı kurmuyoruz — ES ile S3 ortak commit kullanmıyor.

**Sınırları:**

- `_spark_metadata`'yı okumayan bir okuyucu yarım yığının dosyalarını görebilir.
- 8 alanlı tekilleştirme, aynı ms'deki iki özdeş gerçek isteği tek sayar (6.5).

## 8.6 İş yeniden başlatılınca

**Tablo 8.2 — Yeniden başlatma deneyleri (tam tablo: Ek A.5)**

| | r1: `kill -9`, yığınlar arası | r2: `kill -9`, yığın ortası | Kafka durdurma: yığın ortasında hata |
|---|---|---|---|
| İşin ölü kaldığı süre | 62 sn | 63 sn | 131 sn |
| Yeniden başlayınca | batch 9, birikmiş 5.310 satır | yarım batch 10 aynı 1.504 satırla yeniden | yarım batch 6 aynı 1.503 satırla yeniden |
| Yazılan pencerelerde kayıp / çift sayım (beklenen ↔ sayılan) | 0 / 0 | 0 / 0 | 0 / 0 |
| S3'te kayıtsız (yetim) dosya | 0 | 0 | ölçülmedi |
| Pencere başlangıcından Spark yazımına en uzun süre | 555,4 sn | 570 sn | 690 sn (sınır aşıldı) |

Yeniden başlayan iş checkpoint'ten devam ediyor (sonuçlar karşılaştırdığımız, yazılmış pencereler için):

- Commit edilmiş yığınları tekrar okumuyor, bu yüzden **kayıp yok**.
- Yarım yığını aynı aralıkla yeniden işliyor, ama yazma idempotent/atomik olduğu için **çift sayım yok**.
- **Bedeli gecikme:** biriken olaylar tek büyük yığında işleniyor.
- **İş kendiliğinden dönmüyor.** Üç deneyde de yeniden başlatmayı biz yaptık. Gerçek sistemde bir denetleyici gerekir (Kubernetes `restartPolicy`, YARN yeniden deneme).

## 8.7 Pencere gecikmesi ve uyarı hedefi

Normal koşulda sonuç, pencere bitişinden 180 sn sonra yazılıyor (watermark 120 sn + tetik ve yığın süresi). Pencere başlangıcından Spark yazımına en uzun süre 480 sn, sınırın altında.

Sınır iki durumda aşıldı:

- İş çöküp elle başlatıldığında (Kafka durdurma deneyi): 690 sn.
- Gecikme watermark'ı aştığında (10 dk geç veri): 900 sn.

İkisi de 11. bölümdeki kırılma noktaları.

Bu bölümdeki pencere ölçümleri Spark yazım zamanına aittir. Gerçek tetikleyiciden kullanıcıya kadar olan süre ayrıca ölçülmelidir.

# 9. Servis deposu ve arama/pano (Z6, Z9)

## 9.1. Servis deposu (Z6)

Elasticsearch, zaman/yol/durum filtreleri, tarih histogramı, sayısal toplama ve Kibana entegrasyonu nedeniyle seçildi. MongoDB sabit kimlikli erişim ve sık kısmi güncellemede alternatif olabilirdi; karşılaştırmalı hız deneyi yapılmadı. Elasticsearch'te özet sayaçlar aynı belgeye gömülür, kaynak veri kümesi/deney bilgisi izlenebilirlik sağlar. Akışta `akis-5xx` ve `akis-yavas-yol` indekslerinin kimliği deney+pencere başlangıcıdır; yeniden işleme aynı somut indekste aynı belgeyi yeniler. Varsayılan hash routing ile monoton `_id` tek başına sıcak shard oluşturmaz; özel IP/tarih routing veya tek etkin indeks yük yoğunlaştırabilir. MongoDB'de monoton zaman alanı range shard anahtarı olursa yeni yazımlar son aralığa yığılabilir. Laboratuvar ES 1 primary/0 replica; üretim replika ve shard sayısı ölçümle seçilir.

**Tablo 9.1. Erişim desenleri** (sıklıklar tasarım değeridir; p99 sınırı senaryo kartından)

| Sorgu | Sıklık | p99 sınırı | Ölçülen p99 |
|---|---|---:|---|
| Saatlik trafik | Pano açılışında 1 | 200 ms | **27,73 ms** |
| En çok 5xx üreten yollar | Pano açılışında 1 | 200 ms | **27,14 ms** (özet), 93,26 ms (olay indeksi) |
| Son 5xx penceresi, uyarı durumu | Açık pano başına dakikada 2 | 200 ms | **27,32 ms** |
| Pencerenin en yavaş yolu | Pencere değişince 1 | 200 ms | **27,13 ms** |
| Bir yolun son 5xx kayıtlarını arama | Olay incelemesinde | 200 ms | **115,99 ms** |

**Bütün sorgular sınırın altında.** İlk dördünü 1.000'er kez çalıştırdık, hata olmadı (`kanit/z6-servis-olcum.txt`, `z6_*`). Bu dört indeks küçük: en fazla 24 belge. Büyük veride süreyi asıl gösteren, 199.223 belgelik indeksteki 93,26 ve 115,99 ms.

Eski 200 binlik ham veri deneyinde ES 199.223 belge içerir; arama p99 115,99 ms ve toplama p99 93,26 ms (100 çağrı, 5 ısınma hariç) ile hedef karşılandı. 3 milyonluk Spark deneyinin dört sonuç CSV’si ES’ye yüklendi (24/13/4/336 belge; `z9_toplu_*`). Geçmiş olay yükleyicisi ayrı olarak ham veriyi temizleyip IP’yi maskeler. Spark akış özetleri `--es` ile yazılır; ES1 5xx pencere sayısı ES/S3 4/4'tür, içerik eşitliği kanıtı değildir. Z6 sonuç yazımı akışta mevcuttur. Günün en yüksek 5xx oranlı saati sorgusu p50 5,6 ms, p99 10,16 ms (100 çağrı, 5 ısınma hariç), 200 ms hedefi içinde. 14 UTC gün, 15 yerel gün kovasına yayılır. Özetlerde `sum(istek)` kullanılmalı; zaman filtreli yol için gün-yol kırılımı gerekir. Yükleyici strict mapping ve deterministik anahtar kullanır, indeksleri silip yeniden kurar; atomik yayın değildir. 3 milyon ham olayın ES testi yapılmadı.

Kaynak: `kanit/olcumler.csv` (`z9_es_*`, `z9_s3_akis_5xx_satir`), `kanit/es-sorgular.md`, `is/es_mapping.json`, `is/es_yukle.py`, `is/es_toplu_yukle.py`, `is/akis_log.py`, `is/toplu_is.py`; ayrıntı `analiz/k3/z6_servis_deposu.md`.

## 9.2 Arama ve gösterge paneli (Z9)

> Ayrıntı ve ölçüm adları: Ek A.7. Tam istek/yanıtlar: `kanit/es-sorgular.md`. Kod: `is/es_mapping.json`, `is/es_yukle.py`, `is/es_sorgu_olcum.py`, `is/kibana_pano.py`.

**Ne yükledik.** 2 günlük 200.000 satırlık ilk veri (14 günlük 3 milyon satırlık toplu veri değil; o veriden yalnız yukarıdaki özet tablolar yüklendi) toplu hatla aynı temizlikten geçirildi:

- Kirli 375 ve tekrar 402 satır atıldı.
- `ip_bilgisi.csv` ile birleştirildi.
- **199.223 belge** yüklendi (16,5 sn, 29,7 MB).
- Belge `_id`'si 8 alanın SHA-1'i: yeniden yüklemede çift belge oluşmaz.

Akış sonuçları `akis_log.py --es` ile `akis-5xx` ve `akis-yavas-yol` indekslerine `_id = deney|pencere` ile yazılıyor.

**Eşleme kararları** (`dynamic: strict`, tam tablo Ek A.7.2):

- **Tam eşleşme ve terms toplaması için `keyword`:** yol, yol kalıbı, yöntem, durum sınıfı, kurum türü. `text` olsaydı `/urun/123` parçalanır, toplanamazdı.
- **Diğer türler:**
    - `olay_zamani` `date`, `durum` `short`.
    - `ajan` `text` + `ajan.ham` `keyword`: hem sözcükle arama hem dağılım.
- **KVKK:** ham IP ES'ye girmiyor, yalnız son okteti sıfırlanmış `ip_maskeli`.
- **Analizör:** log şablonunda doğal dil yok, Türkçe analizör gerekmedi.
- **`dynamic: strict` neden:** kirli kayıtta tür değişirse eşleme sessizce bozulmasın.
- **Kit ayarı:** 1 parça, 0 replika. Üretimde 3 düğüm, 1 replika (6.3).

**Tablo 9.2 — İki sorgu, 100'er çağrı (`request_cache=false`)**

| Sorgu | Ne | p50 | p99 |
|---|---|---|---|
| Arama | Verinin son 1 saatinde `/odeme` yolunda `durum ≥ 500` | 8,46 ms | 115,99 ms |
| Toplama | 5xx’ler yol kalıbına göre (ilk 5) + kurum türü kırılımı | 6,93 ms | 93,26 ms |

- İkisi de kartın **p99 ≤ 200 ms** sınırının altında.
- Ölçüm sırasında makinede bir Spark akış işi çalışıyordu. p99 birkaç yavaş çağrıdan geliyor (ES'nin kendi `took` medyanı 4 ms).
- Erken örnekte en çok 5xx üreten yol kalıbı `/urun/{n}`. Nihai Spark sıralaması, ayrı 14 günlük veriyle Bölüm 7.2’de verilmiştir.

**Toplu sonuçlar da ES'de (toplu hattın sonuç tabloları `analiz/sonuc_*.csv`, `is/es_toplu_yukle.py`).** Dört `toplu-ozet-*` indeksi var, belge sayıları CSV satırlarına eşit (24, 13, 4, 336). "Her günün en yüksek 5xx saati" sorgusu p50 5,6 ms, p99 10,16 ms (100 çağrı). Sorgu 7.2'deki bulguyu servis deposundan okuyor: patlama saati günden güne değişiyor.

**Pano.** `bsm461-pano`, 30 sn'de bir otomatik yenilenen üç görsel:

1. Saatlik istek / durum sınıfı (toplu veri).
2. Yol kalıbına göre 5xx (toplu veri).
3. Akıştan gelen 5 dk'lık 5xx oranı ve eşik (`akis-5xx`). Akış verisi, pencere kapandıktan ~180 sn sonra geliyor.

Pano ekran görüntüleri Ek C’dedir.

# 10. Veri kalitesi ve bulgular (Z10)

Ham loglarda bilinçli dört kusur vardır: IP çarpıklığı, geç gelen olay, tekrar ve eksik/null alan. Önceki 200 binlik profil çarpıklık/tekrar analizi içindir; aşağıdaki 3 milyonluk 14 UTC günlük nihai toplu koşudan farklıdır. Toplu hat sekiz alanda null kontrolü yapar; kusurlu alan listesiyle karantinaya yazar ve geçerli kayıtları sekiz alanda tekilleştirir. Boş metin, tarih biçimi ve değer aralığı için eksiksiz doğrulama uygulanmış değildir. Akışta 2 dk watermark ve geçerli kayıt tekilleştirmesi kullanılır.

**Tablo 10.1.** Nihai toplu kalite sayımları (`kanit/olcumler.csv`, `z10_*`).

| Kategori | Satır |
|---|---:|
| Ham | 3.000.000 |
| Eksik alan | 3.036 |
| Açık null | 2.991 |
| Toplam karantina | 6.027 |
| Geçerli tekrar fazlası | 5.922 |
| Temiz ve tekil | 2.988.051 |

Normal akış koşusunda 36.065 mesaj, 78 kirli çıktı ve 65 elenen geçerli tekrar kaydedildi (`z8_g10_*`). Uzun gecikmeli stres koşusunda yazılmış sabit pencerelerde %29,982 eksik sayım gözlendi; normal kart koşusuna genellenmez. Dört toplu sonuç CSV'sinde istek toplamı 2.988.051 ve hata toplamı 202.923'tür (hesaplar.csv). 5xx filtresi mevcut kodda `durum >= 500` olarak uygulanır.

**KVKK kararı:** S3 ham sentetik IP bölümleme ve JOIN için korunur. Elasticsearch son okteti sıfırlar; Kibana ham IP göstermez, özetlerde IP tutulmaz. Bu rapordaki birkaç tam IP örneği sentetik veridendir, gerçek bir kişiye ait değildir. Maskeleme anonimleştirme garantisi değildir. Delta sürüm 1'de maskeleme uygulanmış olsa da sürüm 0 tam IP'leri korur; gerçek kişisel veride erişim, hukuki saklama ve eski sürümlerin güvenli yönetimi gerekir. 365 gün senaryo gereksinimi hukuki dayanak değildir.

![Şekil 10.1 — Günün saatlerine göre trafik](../analiz/k3/grafikler/saatlik_trafik.png)

**Şekil 10.1.** 22.00 (Türkiye saati), 14 UTC günlük kesitte 239.005 istekle en yoğun saat dilimidir; grafik günlük ortalama değil saat bazında toplamdır.

![Şekil 10.2 — En çok 5xx üreten 10 yol](../analiz/k3/grafikler/5xx_yollar.png)

**Şekil 10.2.** `/urun/{n}` 77.864 hata ile ilk sıradadır; 1.150.114 istek içinde hata oranı %6,77 olup bu sonuç en yüksek hata oranını göstermez.

![Saatlik 5xx hata oranı, UTC](../analiz/k3/grafikler/saatlik_5xx_isi_haritasi.png)

**Şekil 10.3.** Gün ve saat bazında 5xx hata oranı (UTC). CSV’deki Türkiye saati etiketlerini UTC’ye dönüştürünce 27 Kasım–10 Aralık 2026 arasındaki 14 günün her biri 24 saat içeriyor. Her UTC günde %10’u aşan bir saat var. Bu saatlerde 5xx payı %28,719–33,333, diğer saatlerde en fazla %6,952. Sıçrama saati günden güne değişiyor. Pay, ilgili saatteki 5xx sayısının toplam istek sayısına bölünmesiyle hesaplandı. Türkiye saatiyle ilk ve son takvim günü kısmi. Bölüm 7.2 bulguyu yorumluyor. [Gün-saat CSV’si](../analiz/sonuc_gun_saat.csv) · [Ölçüm kayıtları](../kanit/olcumler.csv)

Kaynak: `is/toplu_is.py`, `is/akis_log.py`, `is/es_yukle.py`, `kanit/olcumler.csv`, `kanit/hesaplar.csv`, `kanit/delta-history.txt`, `analiz/sonuc_saatlik.csv`, `analiz/sonuc_5xx_yol.csv`, `analiz/sonuc_gun_saat.csv`, `analiz/k3/grafikleri_uret.py`; ayrıntı `analiz/k3/z10_veri_kalitesi.md`. KVKK kaynakları: ayrıntılı analizde belirtilen Kurum bağlantıları; 6698 sayılı Kanun, md. 3–4.

# 11. Bu sistem nerede kırılır? (Z11)

> Sayıların kaynağı `kanit/olcumler.csv` (`z11_*`, `z7_kesme_*`, `z8_*`). Her deneyin kanıt dosyası yanında yazılı.

Yedi kırılma noktası belirledik, altısını gerçekten denedik. **En zayıf halkamız tek Kafka düğümü:** bir dakikalık kesinti akış hattını durdurdu ve 600 sn'lik sınırımızı aştırdı. **En tehlikeli kırılmalarımız ise hata vermeyenler:** ikisinde sistem sessizce bekledi ya da eksik sonuç verdi.

Bu bölümde **sonuç süresi**, pencerenin başlangıcından sonucun S3'e yazılmasına kadar geçen en uzun süredir. Uyarının kullanıcının ekranına ulaşmasını ayrıca ölçmedik.

**Tablo 11.1. Kırılma noktaları**

| # | Kırılma noktası | Tetikleyen ne? | Belirtisi ne? | Ne yaparız? | Denendi mi? |
|---|---|---|---|---|---|
| 1 | Tek Kafka düğümü | Düğüm durur | Akış işi zaman aşımıyla çöker | 3 düğüm, `min.insync.replicas=2` | **Evet** |
| 2 | Tek S3 deposu | Depo durur | Toplu iş hata vermeden takılır | Çoğaltmalı depo, süre alarmı | **Evet** |
| 3 | Yarıda kalan yazma | İş yazarken ölür | Düz Parquet hatasız ama eksik okunur | Delta Lake | **Evet** |
| 4 | Çok geç gelen olay | Olay 2 dk'dan fazla gecikir | Pencere sayıları düşük çıkar | Toplu hatla düzeltme | **Evet** |
| 5 | Akış işinin ölmesi | Spark süreci ölür | Yeni pencere yazılmaz | Otomatik yeniden başlatma | **Evet** |
| 6 | Yükün çok artması | Trafik tepenin 10 katına çıkar | Spark'ın belleği dolar, iş çöker | Durumu RocksDB'de tutmak | **Evet** |
| 7 | Elasticsearch'ün durması | Düğüm durur | Pano eski kalır, akış sorgusu durur | 3 düğüm, kopya | Hayır |

## 11.1 Denediklerimiz

### Deney 1: Kafka'yı durdurduk (`kanit/kirilma-deneyi-kafka.md`)

- **Ne gördük?** Kafka 61 sn kapalı kaldı, toplam 88 sn erişilemedi. Akış işi 60 sn sonra çöktü, çöküşten 131 sn sonra elle başlattık. En uzun sonuç süresi **690 sn** oldu, sınırımız 600 sn. Yazılan pencerelerde kayıp ve çift sayım **0**: üretici mesajları bellekte bekletti, Spark checkpoint'ten devam etti.
- **Neye bakınca gördük?** Üretici günlüğünde `Connection refused`, Spark günlüğünde `TimeoutException … 60000ms`.
- **Gerçek sistemde ne yapardık?** Üç Kafka düğümü kurardık, biri ölünce diğerleri devam ederdi. Çöken işi insan beklemeden yeniden başlatan bir denetleyici eklerdik; 131 sn'lik bekleyişin sebebi buydu.

### Deney 2: Toplu iş yazarken S3'ü durdurduk (`kanit/kirilma-deneyi-s3.log`)

**Tablo 11.2. Aynı kesinti, iki ayrı yeniden deneme ayarı** (kesintisiz yazma 14 sn)

| | Varsayılan ayar | Yeniden deneme 1'e indirildi |
|---|---:|---:|
| S3'e erişilemeyen süre | 74 sn | 81 sn |
| S3 durduktan sonra işin bitişi | 112 sn, **başarılı** | 1 sn, **çöktü** |
| Yeni Delta sürümü | 1 | 0 |
| Tabloda okunan satır | 2.988.051 | 2.988.051 |

- **Ne gördük?** Varsayılan ayarda iş kesintiyi atlattı ama **hiçbir hata göstermeden takıldı**. Diğer ayarda hemen çöktü; yeniden çalıştırınca düzeldi. İkisinde de veri bozulmadı, çünkü Delta bitmemiş yazmayı geçerli saymıyor.
- **Neye bakınca gördük?** İşin çıkış koduna, `Broken pipe` hatasına ve Delta sürüm sayısına. Kapsayıcının "healthy" olmasına güvenemedik: S3, healthy göründükten sonra 2 ve 9 sn daha istek kabul etmedi.
- **Gerçek sistemde ne yapardık?** Çoğaltmalı nesne deposu kullanırdık. Yeniden denemeyi açık bırakır, ama normalin birkaç katı süren iş için alarm kurardık.

### Deney 3: Yazma işini yarıda öldürdük (`kanit/atomik-yazma-deneyi.txt`)

- **Ne gördük?** Delta'da 2.988.051 satırın hepsi kaldı. Düz Parquet'te dosyalar taşınırken ölünce **373.506 satır (%12,5)** kaldı ve Spark hata vermedi (ayrıntı 5.3).
- **Neye bakınca gördük?** Önceki ve sonraki satır sayısına. Yalnızca hataya baksaydık fark edemezdik.
- **Gerçek sistemde ne yapardık?** Bütün tabloları Delta'da tutar, her gece satır sayısını önceki günle karşılaştırırdık.

### Deney 4: Olayları 10 dakika geciktirdik (`kanit/watermark-deneyi.md`)

- **Ne gördük?** Yazılan pencerelerde 20.199 olayın 14.143'ü sayıldı, **%29,98'i kayboldu**; sınırımız %1. Gecikme 2 dk'yı aşmayınca kayıp 0.
- **Neye bakınca gördük?** Kafka'daki olayları ayrıca sayıp pencerelerle karşılaştırarak. Akış işinin kendisi hata vermedi.
- **Gerçek sistemde ne yapardık?** Watermark'ı uzatmazdık, uyarı geç kalırdı. Geç olayları her gece toplu hatla yeniden sayardık.

### Deney 5: Akış işini öldürdük (`kanit/yeniden-baslatma-deneyi.md`)

- **Ne gördük?** İki denemede iş 62 ve 63 sn kapalı kaldı. Yazılan pencerelerde kayıp ve çift sayım **0**. En uzun sonuç süresi 570 sn, sınırın içinde ama ucu ucuna.
- **Neye bakınca gördük?** İlerleme günlüğüne: ikinci denemede yarım kalan 10 numaralı yığın aynı verilerle yeniden işlendi.
- **Gerçek sistemde ne yapardık?** İşi bir küme yöneticisinde (ör. Kubernetes) otomatik yeniden başlatırdık.

### Deney 6: Yükü tepeye ve 10 katına çıkardık (`kanit/kirilma-deneyi-tepe-yuk.log`)

**Tablo 11.3. Aynı akış işi, artan yük** (Spark belleği 1 GB, her koşuda 3–4 dakika yük)

| | Senaryo tepesi | 10 katı | 10 katı + RocksDB |
|---|---:|---:|---:|
| Gerçekleşen hız (olay/s) | 1.180 | 10.854 | 10.800 |
| Sonuç | Çalıştı | **121. saniyede çöktü** | **Çalıştı** |
| En uzun yığın (tetik 30 sn) | 13,5 sn | 9,9 sn | 9,2 sn |
| Yazılan pencerelerde kayıp | 0 | ölçülmedi | 0 |
| En uzun sonuç süresi | 480 sn | ölçülmedi | 480 sn |

- **Ne gördük?** Senaryo tepesine çok yakın yükü (1.180 olay/s, hedef 1.200) sorunsuz kaldırdı. 10 katında bellek doldu: Spark, tekrar eden olayları ayıklamak için son dakikaların olaylarını belleğinde tutuyor. Bu durumu RocksDB'ye taşıyan **tek bir ayarla** aynı yük, aynı bellekle çalıştı.
- **Neye bakınca gördük?** Spark günlüğündeki `OutOfMemoryError: Java heap space` hatasına. Çökmeden önceki yığın süreleri normaldi, yani yalnızca hıza baksaydık geleceğini anlayamazdık.
- **Gerçek sistemde ne yapardık?** RocksDB'yi baştan açar, bellek doluluğuna alarm kurardık. Saatler süren yükü ölçmedik.

## 11.2 Denemediklerimiz

- **Elasticsearch'ün durması:** Akış sonuçları S3'e ve Elasticsearch'e ayrı ayrı yazılıyor. Elasticsearch durursa pano ile S3'teki sonuç birbirinden ayrılabilir.

## 11.3 Ne öğrendik?

1. **Hata mesajı beklemek yetmiyor.** Deney 2, 3 ve 4'te sistem şikâyet etmedi, Deney 6'da da çökene kadar belirti vermedi. Alarm yalnızca hataya değil; iş süresine, satır sayısına, kayıp olaya ve belleğe de kurulmalı.
2. **Checkpoint veriyi koruyor, zamanı korumuyor.** Kafka kesintisinde yazılan pencerelerde olay kaybolmadı ama 600 sn sınırı aşıldı. Eksik olan, işi kendiliğinden yeniden başlatacak bir denetleyici.

# 12. Yapay zekâ kullanım beyanı

## Alpcan Ekşi

Depolama, toplu hat, tablo biçimi ve kırılma deneyleri kapsamındaki çalışmalarımda Claude (sohbet) ve Claude Code araçlarından yararlanılmıştır. Yapay zekâ ağırlıklı olarak iş planının hazırlanması, Spark ve deney kodlarının ilk hâlinin yazılıp Docker ortamında denenmesi, ölçümlerin yorumlanması, rapor metinlerinin ilk hâlinin yazılması ve bölümlerin kontrol edilmesi aşamalarında kullanılmıştır. Birleşik raporun son düzenlemesi ve sunumun ilk hâli de Claude Code tarafından hazırlanmıştır.

Karantina, zstd, günde tek dosya, broadcast JOIN ve Delta gibi teknik kararlar gerekçeleriyle Claude Code tarafından önerilmiş, tarafımdan incelenerek kabul edilmiştir. Docker ortamının kurulması, 3 milyon satırlık verinin üretilmesi, kodların depoya eklenmesi ve kayda geçen toplu hat, depolama ve kırılma deneylerinin çalıştırılması tarafımdan yapılmıştır. Bu sırada çıkan hatalar Claude Code'un yardımıyla giderilmiştir. Spark UI ekran görüntülerinin alınması, commit ve birleştirme işleri ile bölümler arasındaki tutarsızlıkların ekip arkadaşlarına iletilmesi de tarafımdan yürütülmüştür.

Bu bölümlerdeki ölçümler söz konusu çalıştırmalardan alınmıştır. `olcumler.csv` içindeki `z5_ui_*`, `z5_s1_*`, `z5_s2_*`, `z5_genel_*`, `z5_patlama_*` ve `z5_normal_*` satırları ekran görüntülerinden ve `analiz/sonuc_*.csv` dosyalarından Claude Code yardımıyla çıkarılmış, tepe yük deneyinin son üç değeri Claude Code tarafından aynı deneyin verisinden hesaplanmıştır. Yapay zekâ yardımıyla ilk hâli hazırlanan dosyalar Ek E'de belirtilmiştir.

## Ümit Çetin

Bu bölümdeki işlerde iki yapay zekâ aracı kullanıldı. **Claude (sohbet)** planlama ve inceleme için kullanıldı: görevleri, kabul ölçütlerini ve rapor yapısını önerdi; Claude Code'un ara raporlarını git geçmişiyle karşılaştırarak doğruladı ve bölümler arasındaki tutarsızlıkları (ör. hata patlaması saatinin iki günlük veriden genellenmesi) düzeltme görevine dönüştürdü. Ekip yol haritasının (Word) gözden geçirilmesinde de kullanıldı. Eşiğin p99 yerine 0,20 seçilmesini Claude Code önerdi, Ümit inceleyip onayladı. **Claude Code** uygulama için kullanıldı: aşağıdaki kodun ve rapor taslaklarının ilk hâlini yazdı, deneyleri Docker ortamında çalıştırdı ve sonuçları `kanit/olcumler.csv`'ye yazdı. Kararları (bölüm sayısı, watermark, eşik, ES eşlemesi, deney tasarımı) Ümit onayladı ya da yönlendirdi; Ümit sunumda bunları savunacak. Rapordaki her sayı, adı `olcumler.csv`'de bulunan gerçek bir komut çıktısından gelir; ölçülmeyen değerler "hesap, ölçülmedi" diye işaretlidir. Commit'lerin yazarı Ümit'in kendi git kimliğidir.

**YZ'siz:** ekran görüntüleri (`kanit/ortam.png`, `kanit/kibana-pano*.png`) Ümit'in; başlangıç kiti (`araclar/`, kit iskeletleri) dersin.

## Hüseyin Yığcı

Bu çalışma kapsamında ChatGPT ve VS Code içerisindeki Codex araçlarından yararlanılmıştır. Yapay zekâ ağırlıklı olarak Python betiklerinin ilk hâlinin yazılması, matematiksel hesaplamaların kodlanması, mimari şema ve garanti tablosunun oluşturulması, veri görselleştirme, teknik rapor taslaklarının hazırlanması ve rapor bölümlerinin birleştirilmesi aşamalarında kullanılmıştır.

Z0, Z1, Z6, Z10 ve Z11 kapsamındaki teknik planlama, kaynak kod ve deney kanıtlarının incelenmesi, analiz yöntemlerinin değerlendirilmesi ve sonuçların yorumlanmasında da yapay zekâ desteği alınmıştır. Önerilen çözümlerin gözden geçirilmesi, ekip geri bildirimleri doğrultusunda çalışmaların yönlendirilmesi, GitHub entegrasyonu ve teslim hazırlıkları tarafımdan yürütülmüştür.

Grafikler mevcut Spark sonuç CSV’lerinden Python/Matplotlib ile üretilmiştir. Son rapor hazırlığında Codex, sade mimari şema, hata patlaması ısı haritası, sorgu ölçüm betiği, kurulum kontrol listesi ve rapor üretim araçlarının hazırlanmasına destek olmuştur. Deney sonuçları ekip üyelerinin gerçek ölçüm ve kanıt dosyalarından alınmış, hesaplanan değerler gerçek ölçümlerden ayrı tutulmuştur. Bu kapsamda tarafımdan yeni bir Docker, Spark, Kafka veya Elasticsearch performans deneyi gerçekleştirilmemiştir.

Yapay zekâ yardımıyla ilk hâli hazırlanan dosyalar Ek E’de belirtilmiştir. Kullanılan yöntemlerin, teknik kararların ve teslim edilen çalışmaların sorumluluğu proje ekibine aittir.

# 13. Katkı beyanı

## Alpcan Ekşi

- **Toplu hat (Z5):** 3 milyon satırlık verinin üretilmesi, temizleme ve JOIN işinin çalıştırılması, iki toplu sorunun sonuçları, `explain()` ve Spark UI kanıtları, broadcast ile sort-merge JOIN ölçümü.
- **Depolama (Z2, Z4):** JSON, Parquet ve üç kodeğin ölçümü; `tarih=…/` düzeni; 112 dosyanın 14'e indirilmesinin önce ve sonra ölçümü.
- **Tablo biçimi (Z7):** Delta sürümleri, zaman yolculuğu, IP maskeleme, yarıda kesilen yazma deneyi.
- **Kirli veri (Z10):** karantina kararı ve toplu hattaki kirli, tekrar ve temiz kayıt sayımları.
- **Kırılma deneyleri (Z11):** toplu iş yazarken S3'ün durdurulması, akış hattının tepe yükü ve 10 katı.
- **Rapor ve README:** 5. ve 7. bölümler, README'deki sıfırdan çalıştırma adımları. Bu işlerde yapay zekâ kullanımı 12. bölümde beyan edildi.

**Onay ve tarih:** Onaylıyorum. Alpcan Ekşi, 11 Aralık 2026

## Ümit Çetin

- **Bölümleme, çoğaltma, tutarlılık (Z3):** bölüm anahtarı adaylarının ve sıcak noktanın ölçümü, tuzlama önce/sonra, Kafka konusunun bölüm sayısı kararı (6 bölüm, ölçümle), çoğaltma tablosu ve PACELC sınıfı.
- **Akış hattı (Z8):** iki akış sorusunu cevaplayan Spark Structured Streaming işi (kayan/sabit pencere, 2 dk watermark, 0,20 eşiği), watermark (geç veri) deneyi, iki yeniden başlatma deneyi ve teslim garantisi.
- **Arama ve pano (Z9):** Elasticsearch eşlemesi, toplu verinin ve akış sonuçlarının yüklenmesi, iki sorgunun p50/p99 ölçümü, Kibana panosu.
- **Kırılma deneyi (Z11):** Kafka durdurma deneyi (üretici, akış işi, kayıp/çift sayım, gecikme) ve "gerçek sistemde ne yapardık". Ayrıca depo kurulumu, ortam (Docker belleği, kit doğrulama) ve README'deki akış/arama adımları.

**Onay ve tarih:** Onaylıyorum. Ümit Çetin, 11 Aralık 2026

## Hüseyin Yığcı

Z0 mimari ve garanti analizi, Z1 ölçek/eşik hesapları, Z6 servis deposu değerlendirmesi, Z10 veri kalitesi ve KVKK değerlendirmesi ile toplu grafikler, Z11 kırılma tablosu, hesapların izlenebilirliği ve rapor birleştirme. Alpcan'ın toplu/S3/Delta ve Ümit'in Kafka, Spark akış ve Elasticsearch deneylerinin kanıtlarını değerlendirdi ve ortak rapora bağladı. Deneylerin yürütücülüğü ilgili üyenin katkı beyanında yer alır.

**Onay ve tarih:** Onaylıyorum. Hüseyin Yığcı, 11 Aralık 2026

# Ekler

## Kaynakça

1. Sümeyye Kaynak. *BSM 461 Büyük Veriye Giriş — Dönem Projesi: Ödev Yönergesi*, 2026–2027 Güz. Bölümler 3–10.
2. BSM 461, *Hafta 1 Ders Notu* (H01-ders-notu.pdf), s. 11, §7. Tek makine eşik tablosu.
3. B231210020 ekibi, *Big Data Proje Roadmapi (v2)*. Şablon, ekip, iş bölümü ve teslim akışı.
4. B231210020. [Ölçüm kayıtları](../kanit/olcumler.csv), [türetilmiş hesaplar](../kanit/hesaplar.csv) ve [proje kaynak kodu](https://github.com/cetinumit/BSM461_Proje_1-A_B231210020).
5. Kişisel Verileri Koruma Kurumu. [2022/774 karar özeti, Kanun’un 3. ve 4. maddeleri](https://www.kvkk.gov.tr/Icerik/7571/2022-774) ve [kişisel verilerin silinmesi, yok edilmesi veya anonim hâle getirilmesi](https://www.kvkk.gov.tr/Icerik/2038/kisisel-verilerin-silinmesi-yok-edilmesi-veya-anonim-hale-getirilmesi).
6. Elastic. *Elasticsearch Guide [8.15]*: [The routing field](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/mapping-routing-field.html), [Bulk API](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/docs-bulk.html) ve [Near real-time search](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/near-real-time.html).
7. MongoDB. *Database Manual v7.0*: [Sharding](https://www.mongodb.com/docs/v7.0/sharding/) ve [Atomicity and Transactions](https://www.mongodb.com/docs/v7.0/core/write-operations-atomicity/).
8. Apache Spark. [Spark 3.5.3 Structured Streaming Programming Guide](https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html).


## Ek A — Akış hattı ve arama (Elasticsearch) ayrıntısı (Bölüm 8 ve 9.2)

> 8. bölümden taşınan ayrıntılar: ölçüm adları (köşeli parantez = `kanit/olcumler.csv`'deki satır), tam tablolar ve deney zaman çizelgeleri. Ham kanıtlar: `kanit/watermark-deneyi.md`, `kanit/yeniden-baslatma-deneyi.md`, `kanit/kirilma-deneyi-kafka.md`, `kanit/uyari-gosterimi.md`.
>
> **Koşu adları** (kanıt dosyalarının adları): **g10** ilk akış koşusu (kart koşulu, 12 dk) · **g12** Kafka durdurma deneyi ·
> **w-kart / w-gec30 / w-gec30-10dk** geç veri (watermark) deneyi koşuları · **r1 / r2** yeniden başlatma deneyleri
> (`kill -9` yığınlar arasında / yığın ortasında) · **es1** sonuçları Elasticsearch'e de yazan koşu ·
> **uyari-demo / uyari-demo2** düşük eşikli uyarı gösterimi (0,10 / 0,05).

## A.1 Eşik ve canlı uyarı (8.1'e)

**Eşik 0,20.** İki günlük erken örnekteki 2.874 adet 5 dk pencerede 5xx oranı:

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
    - Pencere başlangıcından Spark yazımına en uzun süre 480 sn `[z8_w-kart_gecikme_baslangic_max]` (600 sn'nin altında).
- **Geç veri deneyi.** Ayrıntılar `kanit/watermark-deneyi.md`'de.

**Tablo A.1 — Geç veri oranı ve watermark kaybı (her koşu 30.000 olay, watermark 2 dk)**

| Koşu | Geç oranı / en çok gecikme | >2 dk geç gelen | Spark'ın attığı | Kaçan (yazılan pencerelerde) | Pencere başlangıcından Spark yazımına en uzun süre |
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

**Teslim garantisinin kapsamı:** S3'teki pencere sonuçlarında tam bir kez gösterdik (yeniden başlatma deneyleri r1, r2 ve Kafka durdurma deneyi); Elasticsearch dahil bütün hat için bu iddiayı kurmuyoruz — ES ile S3 ortak commit kullanmıyor.

Spark yığınları yeniden **işliyor** (okuma en az bir kez), ama S3'e sonucu ikinci kez **yazmıyor**. ES'ye yazma ile S3'e yazma ayrı sorgularda, ayrı checkpoint'lerle yürüyor. Biri yazıp öteki yazmadan iş ölürse iki depo bir süre farklı olabilir. Bu yüzden iddiayı S3 ile sınırlıyoruz.

**Sınırları:**

- `_spark_metadata`'yı okumayan bir okuyucu (ör. S3 klasörünü doğrudan okuyan DuckDB) yarım kalmış bir yığının dosyalarını görebilir.
- Tekilleştirme 8 alana dayanıyor. Aynı ms'de aynı içerikli iki gerçek istek tek sayılır (6.5).

## A.5 Yeniden başlatma deneyleri (8.6'ya)

Ayrıntı: `kanit/yeniden-baslatma-deneyi.md`.

**Tablo A.2 — Yeniden başlatma: önce / sonra**

| | r1: `kill -9`, yığınlar arası | r2: `kill -9`, yığın ortasında | g12: Kafka kesintisi, yığın ortasında hata |
|---|---|---|---|
| Ölmeden önce tamamlanan son yığın | batch 8 | batch 9; batch 10 yarımda | `hata_orani`, `kirli`: batch 5 (batch 6 yarım kaldı); `yavas_yol`: batch 6 |
| İşin ölü kaldığı süre | 62 sn | 63 sn | 131 sn |
| Yeniden başlayınca ilk yığın | batch 9: 5.310 satır, 20.343 ms | batch 10 yeniden, 1.504 satır; sonra 6.009 satır | `hata_orani`, `kirli`: batch 6 yeniden, aynı 1.503 satır; `yavas_yol` batch 7'den devam. Ardından birikmiş yığın 11.976 satır |
| Kayan pencereler: beklenen ↔ sayılan | 89.727 ↔ 89.727, fark 0 | fark 0 | 81.987 ↔ 81.987, fark 0 |
| Sabit pencerelerde kaçan | 0 | 0 | 0 |
| S3'te `_spark_metadata`'ya kayıtsız (yetim) dosya | 0 / 30 (`hata_orani`), 0 / 63 (`kirli`) | 0 / 31, 0 / 60 | ölçülmedi |
| Pencere başlangıcından Spark yazımına en uzun süre | 555,4 sn | 570 sn | 690 sn |

Yeniden başlayan iş:

- Checkpoint'teki son commit edilmiş yığından sonrasını okuyor, bu yüzden **kayıp yok**.
- Commit edilmemiş yığını aynı ofset aralığıyla yeniden işliyor. Yazma idempotent/atomik olduğu için **çift sayım yok** (A.4).
- Ölü kalınan süre gecikmeye ekleniyor. Biriken olaylar tek bir büyük yığında işleniyor (r1'de normalin ≈ 3,5 katı, r2'de ≈ 4 katı).
- **İş kendiliğinden yeniden başlamıyor.** İki deneyde de yeniden başlatmayı biz yaptık. Gerçek sistemde bir denetleyici (Kubernetes `restartPolicy`, YARN yeniden deneme) gerekir.

## A.6 Gecikme (8.7'ye)

| Koşu | Pencere bitişinden yazılmaya: en az / medyan / en çok | Pencere başlangıcından Spark yazımına en uzun süre |
|---|---|---|
| g10 (kart koşulu, 36.000 olay, 12 dk) | 180 / 180 / 180 sn | 480 sn |
| g12 (Kafka 61 sn durdu, iş çöktü) | 180 / 180 / 390 sn | 690 sn (sınır aşıldı) |
| w-gec30-10dk (10 dk geç veri) | 180 / 180 / 600 sn | 900 sn (sınır aşıldı) |

180 sn = watermark 120 sn + tetik/yığın süresi. Yığın süresi medyan ≈ 10 sn (`kanit/akis-ilerleme-*.jsonl`).

## A.7 Elasticsearch ve Kibana ayrıntısı (Bölüm 9.2)

### A.7.1 Yükleme

İki günlük erken S3 örneği (`ham/log/`, 200.000 ham satır) aynı temizlikten geçirildi:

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
| **Arama** | Verinin son 1 saatinde `yol = /odeme` ve `durum ≥ 500` (bool + filter, en yeni 10 belge) | 8,46 ms | 115,99 ms | 4,0 / 112 ms |
| **Toplama** | 5xx'ler `yol_kalibi`'na göre terms (ilk 10) + her yolda `kurum_turu` alt toplaması | 6,93 ms | 93,26 ms | 4,0 / 90 ms |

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

## Ek B — Ayrıntılı omurga ve garanti tablosu

![Şekil B.1 — Ayrıntılı sistem omurgası](../analiz/k3/grafikler/mimari.png)

**Şekil B.1.** Numara verilmiş bağlantılar ve uygulanan iki Elasticsearch yükleme yolu.

**Tablo B.1.** Ok bazında kopya, sıra ve ağ bölünmesi davranışı. Kopya dayanıklı bağımsız replika anlamındadır; aşağıda belirtilen tüm S3 çıktıları aynı yerel servis/volume üzerindedir.

| Ok | Kopya | Sıra | Ağ bölünmesi / kesinti |
|---|---|---|---|
| 01 Kaynak → üretici | RAM | Üretim sırası | Yerel; süreç durursa tampon kaybı olabilir. |
| 02 Üretici → Kafka | RF1 | Bölüm içi | acks=all; tek broker yoksa bekleme/hata. |
| 03 Üretici → ham S3 | 1 | Dosya içi | PUT ve tüm küme yayını kesilebilir. |
| 04 S3 → Batch | 1 | Global yok | Okuma durur; sabit girdiden yeniden çalıştır. |
| 05 Batch → Parquet | 1 | Global yok | Overwrite yarıda kalabilir. |
| 06 Parquet → Batch | 1 | Global yok | Eksik girdi veya okuma hatası. |
| 07 Batch → Delta | 1 | Commit sürümü | Commit edilmemiş dosya tabloya görünmez; toplu S3 kesinti deneyinde eski sürüm korundu. |
| 08 Batch → CSV/grafik | 1 yerel | Sorgu sırası | Yerel kesintide kısmi çıktı; yeniden üret. |
| 09 Kafka → Streaming | RF1 | Bölüm/ofset | Okuma kesilebilir; checkpoint ile devam. |
| 10 Streaming → Parquet | 1 | Yığın/pencere | Metadata commit veya batch_id overwrite; koşullu güvence. |
| 11 Streaming → checkpoint | 1 | Yığın ilerlemesi | Yazım kesilirse ilerleme durabilir. |
| 12 checkpoint → Streaming | 1 | Ofset/state | Erişim yoksa güvenli devam doğrulanamaz. |
| 13 S3 → Python yükleyici | 1 | Global yok | Okuma kesilir; yeniden yüklemeden önce kontrol. |
| 14 Yükleyici → ES | 1 primary | Global yok | Bulk kısmi hata; deterministik kimlik. |
| 15 Streaming → ES | 1 primary | Pencere kimliği | Bulk hata; S3 ile ortak commit yok. |
| 16 ES → Kibana | 1 kaynak | Global yok | Sorgu hata verir veya eski görünüm kalır. |
| 17 CSV → ES (Python yükleyici) | 1 primary | Anahtar sütunları, global sıra yok | İndeks silinip yeniden kurulur; kesintide kısmi yayın riski. Sürümlü indeks/alias önerilir. |

## Ek C — Arayüz ve ortam kanıtı

Farkı en iyi bu ekran gösteriyor. Aynı okuma aşaması sort-merge ile **20,9 MiB** (aşama 284), broadcast ile **3,0 KiB** (aşama 276) shuffle verisi yazıyor.

![Şekil C.1 — Spark görev zaman çizelgesi](../kanit/spark-ui-gorev-suresi-1.png)

![Şekil C.2 — Spark görev özeti](../kanit/spark-ui-gorev-suresi-2.png)

Bu aşamada 10 görev var. Medyan ve en uzun görev 0,2 sn, en kısası 74 ms. Kısa olan görev 105.206 satır, diğerleri yaklaşık 320.000 satır okumuş. Bekleten yavaş bir görev olmadığı için **okuma aşamasında çarpıklık yok**. Bu ekran yalnızca okuma tarafını gösterir. IP'ye göre dağıtımdaki çarpıklık 6. bölümde ölçüldü.

![Şekil C.3](../kanit/kibana-pano.png)

**Şekil C.3 — Kibana panosu `bsm461-pano` (son 3 gün).** Üstte saatlik istek sayısı durum sınıfına göre: iki günün gündüz/gece döngüsü ve 5xx'in (mavi) arttığı saatler görünüyor. Altta solda 5xx'lerin yol kalıbına göre dağılımı (`/urun/{n}` açık ara önde), sağda akış paneli.

![Şekil C.4](../kanit/kibana-pano-akis.png)

**Şekil C.4 — Akış paneli, sonuçları ES'ye de yazan akış koşusu (es1) (eşik 0,20, yatay çizgi).** 5 dk'lık kayan pencerelerin 5xx oranı akış işinden Elasticsearch'e yazıldı. 12:06 UTC penceresi (eksende Türkiye saatiyle 15:06) 0,2456 ile eşiği geçti ve `uyari=true` yazıldı. Bu, üretici başlarken oluşan 281 olaylık bir kenar pencere (bkz. 8.1).

![Şekil C.5 — Ortam doğrulama çıktısı](../kanit/ortam.png)

**Şekil C.5.** Ortam doğrulaması — 2026-12-11 13:35 · Windows 10, Docker Desktop 29.6.1 (WSL2), Docker belleği 7,76 GiB (.wslconfig memory=8GB). [Ortam bilgileri](../kanit/ortam.txt)

## Ek D — Veri sözlüğü ve deney dosyaları

**Tablo D.1.** Üretici olay şeması.

| Alan | JSON türü | Anlam |
|---|---|---|
| `olay_zamani` | string, ISO-8601 UTC, ms (`…Z`) | İsteğin sunucuya geldiği an (olay zamanı; Kafka'ya yazılma anı değil) |
| `ip` | string (IPv4) | İsteği yapan istemcinin IP adresi; Kafka mesaj anahtarı ve `ip_bilgisi.csv` ile join anahtarı |
| `yontem` | string | HTTP yöntemi |
| `yol` | string | İstenen URL yolu; `/urun/{n}` ve `/api/stok/{n}` n=1…500 |
| `durum` | integer | HTTP durum kodu |
| `bayt` | integer | Yanıt boyutu (bayt) |
| `sure_ms` | float (1 ondalık) | Yanıt süresi (ms) |
| `ajan` | string | İstemci yazılımı (User-Agent) |

IP boyut tablosunda ülke ve kurum türü bulunur. [Tam veri sözlüğü ve kusur örnekleri](../analiz/veri_sozlugu.md)

- Toplu iş: [fiziksel plan](../kanit/explain-1.txt), [Delta geçmişi](../kanit/delta-history.txt), [kesilen yazma](../kanit/atomik-yazma-deneyi.txt), [S3 kesinti günlüğü](../kanit/kirilma-deneyi-s3.log) ve [gün-saat sonuçları](../analiz/sonuc_gun_saat.csv).
- Akış: [Kafka kesintisi (Kafka durdurma deneyi)](../kanit/kirilma-deneyi-kafka.md), [r1 ve r2 yeniden başlatma koşuları](../kanit/yeniden-baslatma-deneyi.md), [watermark deneyi](../kanit/watermark-deneyi.md) ve [uyarı gösterimi](../kanit/uyari-gosterimi.md).
- Servis deposu: [arama ve toplama sorguları](../kanit/es-sorgular.md). Spark CSV’lerinin Elasticsearch özet indekslerine aktarımı ve günlük en yüksek 5xx saati sorgusudur.
- [Tüm ölçümler](../kanit/olcumler.csv) ve [matematiksel hesaplar](../kanit/hesaplar.csv). Kaynak satırları rapordaki ölçüm anahtarlarıyla bulunabilir.

## Ek E — Yapay zekânın ilk hâlini yazdığı dosyalar

### Alpcan Ekşi

**Claude Code'un ilk hâlini yazdığı dosyalar:** `is/toplu_is.py`, `is/bicim_olcum.py`, `is/dosya_duzeni.py`, `is/delta_deneyi.py`, `is/pencere_farki.py`, `analiz/kirilma_s3.sh`, `analiz/kirilma_tepe_yuk.sh`, `analiz/yavas_yol.py`, `rapor/02_ozet.md`, `rapor/05_depolama.md`, `rapor/07_toplu_hat.md`, `rapor/11_kirilma.md`, `rapor/03_mimari.md`'nin son hâli, sunum, README'deki "Sıfırdan çalıştırma" bölümü, bu dosya ve `rapor/13_katki_k1.md`.

### Ümit Çetin

**Claude Code'un yazdığı (ilk hâl) dosyalar:**

- Akış hattı ve ölçüm: `is/akis_log.py`, `is/akis_ozet.py`, `is/esik_hesapla.py`, `is/bolumleme_olcum.py`
- Elasticsearch / Kibana: `is/es_mapping.json`, `is/es_yukle.py`, `is/es_sorgu_olcum.py`, `is/kibana_pano.py`
- Analiz ve deney betikleri: `analiz/kafka_bolum_dagilimi.py`, `analiz/konu_sifirla.py`, `analiz/akis_deneyi.sh`, `analiz/kirilma_kafka.sh`, `analiz/kusur_ornekleri.py`, `analiz/alan_profili.py`, `analiz/olay_boyutu.py`, `analiz/veri_sozlugu.md`
- Rapor taslakları: `rapor/06_bolumleme.md`, `rapor/08_akis.md`, `rapor/09b_arama.md`, `rapor/ek_akis_deneyleri.md`, bu dosya ve `rapor/13_katki_k2.md`; README'deki "Akış hattı ve arama" bölümü
- Deney yazıları: `kanit/kirilma-deneyi-kafka.md`, `kanit/watermark-deneyi.md`, `kanit/yeniden-baslatma-deneyi.md`, `kanit/uyari-gosterimi.md`, `kanit/es-sorgular.md`
- Komut çıktıları (elle yazılmadı): `kanit/*.txt`, `kanit/*.log`, `kanit/akis-ilerleme-*.jsonl`, `kanit/olcumler.csv` satırları
- Kitte tek değişiklik: `docker-compose.yml` S3 sağlık denetimi (`localhost` → `127.0.0.1`)

### Hüseyin Yığcı

**ChatGPT ve Codex'in ilk hâlini hazırladığı dosyalar:**

- Analiz ve hesaplama: `analiz/k3/z0_mimari_ve_garantiler.md`, `analiz/k3/z1_olcek.md`, `analiz/k3/z6_servis_deposu.md`, `analiz/k3/z10_veri_kalitesi.md`, `analiz/k3/z11_kirilma_tablosu.md`, `analiz/k3/grafikleri_uret.py`, `analiz/k3/rapor_gorselleri.py`, `analiz/k3/servis_sorgu_olc.py`, `analiz/k3/grafikler/mimari.dot`, `kanit/hesaplar.csv`
- Rapor ve rapor üretimi: `rapor/03_mimari.md`, `rapor/04_olcek.md`, `rapor/09a_servis_deposu.md`, `rapor/10_veri_kalitesi.md`, `rapor/11_kirilma.md`, `rapor/12_yz_beyani_k3.md`, `rapor/teslim_taslagi.md`, `rapor/temiz_kurulum_kontrol_listesi.md`, `rapor/raporu_birlestir.py`, `rapor/raporu_disa_aktar.py`
- YZ yardımıyla hazırlanan betiklerden üretilen görseller (`analiz/k3/grafikler/`): `5xx_yollar.png`, `mimari.png`, `mimari.svg`, `mimari_sade.png`, `saatlik_trafik.png`, `saatlik_5xx_isi_haritasi.png`

Z11'in (`rapor/11_kirilma.md`) sonraki düzenlemelerine Alpcan da katkı sağlamıştır.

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
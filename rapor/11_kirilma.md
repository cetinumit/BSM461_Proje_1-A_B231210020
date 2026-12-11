# 11. Bu sistem nerede kırılır? (Z11)

Senaryo 600 sn akış cevabı, geç veri nedeniyle en fazla %1 sayım kaybı, p99 ≤200 ms servis yanıtı gerektirir. Yedi kırılma noktası incelendi; beşi gerçek deney kategorisi, ikisi teorik/ek ölçüm gerektiren senaryodur. Pencere yazım gecikmesi, pencere başlangıcı ile Spark çıktı zaman damgası arasındaki farktır; doğrudan uyarının kullanıcıya teslim süresi değildir.

**Tablo 11.1.** Kırılma noktaları, kanıt ve önerilen toparlanma.

| Nokta / tetikleyici | Belirti ve ölçüm | Karar ve çözüm |
|---|---|---|
| Kafka tek broker kesintisi (G12) | 61 sn kapalı, 88 sn erişilemez; Spark 60 sn zaman aşımı, durduktan 131 sn sonra elle restart. Pencere yazımı 690 sn. | 600 sn bütçesi aşılır. RF3/min ISR2, çok broker, otomatik restart ve lag takibi önerilir. |
| Spark kill -9 (r1/r2) | r1 62 sn, r2 63 sn durdu; yazım maks. 555,4/570 sn. Yazılmış pencerelerde sayım farkı 0. | Checkpoint toparlanması deney kapsamı içinde çalıştı. ES ve fiziksel overwrite kesintisine genellenmez. |
| Geç veri 10 dk stres | Yazılmış sabit pencerelerde 20.199 beklenen /14.143 sayılan, 6.056 eksik (%29,982). Yazım maks. 900 sn. | Kart dışı yükte doğruluk ve süre bozulur. Ham arşivden toplu uzlaştırma, watermark ayarı önerilir. |
| SeaweedFS erişim kaybı (gerçek toplu deney) | Varsayılan: 74 sn erişilemez, stop sonrası 112 sn'de başarı; hızlı hata: 81 sn erişilemez, stop sonrası 1 sn'de çökme; yeni sürüm yok, 2.988.051 satır korunur; elle tekrar başarı. | Retry ile bekleme veya hızlı hata + yeniden çalışma; Delta commit eski sürümü korudu. Akış ve disk kaybına genellenmez. |
| Tepe yük / sıcak IP (tam hat denenmedi) | 1.200 olay/s hedef; 6 bölümde en dolu/ortalama 1,409. Kafka bileşeni tüketim medyanı 52.843,4 mesaj/s. | Kafka bileşen ölçümü tüm hattı kanıtlamaz; lag, state, S3 I/O ve uyarı birlikte ölçülmeli. |
| ES kesintisi / kısmi bulk (teorik) | ES ile Parquet ortak commit kullanmaz; farklı pencere sayıları oluşabilir. | İdempotent kimlik, kaynak/indeks uzlaştırması, sürümlü alias ve yeniden deneme. |
| Delta / çıplak Parquet overwrite kill -9 | Başlangıç 2.988.051 satır. Delta eski sürümü 2.988.051 satırla okur; Parquet yazarken okuma hatası, taşıma sırasında 373.506 satır. | Delta commit görünürlüğü testte önceki sürümü korur; çıplak Parquet overwrite atomik değil. |

**Deneylerin yorumu.** G12'de üretici yeniden deneme ve Spark checkpoint kullanmasına rağmen hizmet tamamen kesilmiş ve pencere gecikmesi hedefi aşmıştır. G12, r1 ve r2'de sıfır pencere farkı yalnızca kapanmış/yazılmış pencerelerin Kafka referansıyla uzlaştırılmasına aittir. Kapanmamış pencereler, arşiv ve ES hedefi için global kayıpsız/exactly-once iddiası kurulamaz. G11 kart koşusunda ve %30 geç/en fazla 2 dk koşusunda yazılmış sabit pencerelerde fark 0; 10 dk stres koşusunda %29,982 fark vardır. Bu, watermark doğruluk-gecikme ödünleşimini gösterir. ES1'de bir gerçek uyarı penceresi görüldü (281 olay, oran 0,2456); tetikleyici olaydan görünürlüğe kadar uçtan uca süre ölçülmedi.

**Tablo biçimi deneyi.** Aynı 2.988.051 satırlık sağlam veri üzerine overwrite çalışırken işlem öldürüldü. Delta'da commit yok, 10 sahipsiz yeni dosya okuyucuya görünmüyor. Parquet yazarken `UNABLE_TO_INFER_SCHEMA` hatası oluştu; CSV'deki 0 başarılı sıfır satırlık okuma değildir. Taşıma aşamasında 373.506 satırlık kısmi okuma oluştu. Delta'nın tablo sürümü garantisi, depolama servisi kaybı veya tüm dış hedeflerin birlikte atomik olması anlamına gelmez.

**Neye bakınca gördük? (Deney kanıtları)**

- Kafka G12: üretici günlüğündeki `Connection refused` ve Spark günlüğündeki 60.000 ms ofset `TimeoutException` satırları kesintiyi; `akis-ozet-g12.txt` içindeki pencere karşılaştırması ve gecikme özeti toparlanmanın kapsamını gösterdi.
- Spark r1: `akis-ilerleme-r1.jsonl` ilerleme kesintisi ve yeniden başlatma kaydı ile `akis-ozet-r1.txt` sayım kontrolü ve `_spark_metadata`/dosya karşılaştırması toparlanmayı gösterdi.
- Spark r2: `yeniden-baslatma-deneyi.md` içindeki yeniden görülen batch 10 ve aynı ofset aralığı yeniden oynatmayı; `akis-ozet-r2.txt` ve dosya/metadata karşılaştırması yazılmış pencerelerdeki farkın sıfır olduğunu gösterdi.
- Watermark: `akis-ozet-w-gec30-10dk.txt` içindeki Kafka referansı–Spark pencere toplamı karşılaştırması (20.199/14.143) ile watermark eleme sayacı kaybı gösterdi.
- Delta/Parquet: `atomik-yazma-deneyi.txt` içindeki önce/sonra satır sayıları, Delta commit geçmişi ve sahipsiz dosya sayısı ile Parquet `UNABLE_TO_INFER_SCHEMA` hatası / 373.506 satırlık kısmi okuma, atomiklik farkını gösterdi.

Akış sırasında S3 checkpoint kesintisi, tam hat tepe yükü ve ES kesintisi deneyleri bu veri kesitinde gerçekleştirilmiş değildir; beklenen belirtiler, ölçüm sonucu olarak raporlanmaz.

**S3 deneyinin yorumu.** Kesintisiz yazma 14 sn (`z11_s3_kesintisiz_yazma`). Varsayılan S3A denemesinde (attempts.maximum=20) stop komutundan istek kabulüne 74 sn, işin bitişine 112 sn; çıkış 0, bir yeni Delta sürümü ve 2.988.051 okunabilir satır. Hızlı hata ayarında (attempts.maximum=1, retry.limit=1) erişilememe 81 sn, stop sonrası çökme 1 sn, çıkış 1; yeni sürüm 0, önceki 2.988.051 satır okunabilir. Elle yeniden çalıştırmada çıkış 0 ve 2.988.051 satır. Süreler stop komutundan itibaren ölçülmüştür; akış/checkpoint kesintisi veya fiziksel disk kaybı deneyi değildir. Kaynak: `kanit/kirilma-deneyi-s3.log` ve `z11_s3_varsayilan_*`, `z11_s3_hizli_hata_*`, `z11_s3_toparlanma_satir`.

**Kanıtlar.** `kanit/kirilma-deneyi-kafka.md` (G12; `z11_kafka_*`, `z8_g12_*`), `kanit/yeniden-baslatma-deneyi.md` (`z8_r1_*`, `z8_r2_*`), `kanit/watermark-deneyi.md` (`z8_w-gec30-10dk_*`, `z8_w-kart_*`), `kanit/atomik-yazma-deneyi.txt` (`z7_kesme_*`), `kanit/delta-history.txt`, `kanit/uyari-gosterimi.md`, `kanit/olcumler.csv`. Ayrıntılı tablo ve çözümler `analiz/k3/z11_kirilma_tablosu.md` dosyasındadır. Tam hat tepe yükü, akış sırasında S3 checkpoint kesintisi, ES yeniden oynatma ve uçtan uca uyarı görünürlüğü henüz deneyle gösterilmemiştir.

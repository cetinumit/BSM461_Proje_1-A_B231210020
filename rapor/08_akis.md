# 8. Akış hattı (Z8)

> Sayılar `kanit/olcumler.csv`'den; ölçüm adları, tam tablolar ve zaman çizelgeleri **Ek A**'da (`rapor/ek_akis_deneyleri.md`).
> Koşu adları (es1, w-kart, r1 …) kanıt dosyalarının adlarıdır; ilk geçtikleri yerde açıklanır.
> Kod: `is/akis_log.py`, `is/akis_ozet.py`, `analiz/akis_deneyi.sh`, `analiz/kirilma_kafka.sh`.

## 8.1 İki akış sorusu ve pencereler

**Şekil 8.1 — Akış hattı**

```
uretici.py ──(anahtar=ip, acks=all, idempotent)──► Kafka "web-loglari" (6 bölüm, RF 1)
                                                         │  startingOffsets=earliest, tetik 30 sn
                                                         ▼
                                   Spark Structured Streaming (is/akis_log.py)
                    JSON çöz → kirli mi? ──evet──► kirli/        (Parquet, eksik alan / boş değer)
                                     │hayır
                    watermark 2 dk + dropDuplicatesWithinWatermark(8 alan)
                       ├── Akış 1: kayan pencere 5 dk / 1 dk → 5xx oranı, uyarı = oran > 0,20 → hata_orani/  (Parquet hedefi)
                       │                                                                       └► Elasticsearch akis-5xx (--es)
                       └── Akış 2: sabit pencere 5 dk × yol kalıbı → ort. süre, en yavaş yol → yavas_yol/batch_id=N (foreachBatch)
                                                                                                └► Elasticsearch akis-yavas-yol (--es)
```

| Soru | Pencere | Neden |
|---|---|---|
| **Akış 1:** Son 5 dakikada 5xx oranı eşiği aştı mı? | **Kayan**, 5 dk, 1 dk kayma | Soru her dakika yeniden soruluyor. Sabit pencere bir patlamayı ikiye bölüp ikisinde de eşiğin altında gösterebilir. Kayan pencere patlamayı en geç 1 dk sonra kapatır. |
| **Akış 2:** Pencerede ortalama yanıt süresi en yüksek yol? | **Sabit**, 5 dk, yol kalıbına göre (`/urun/123` → `/urun/{n}`) | Bir sıralama sorusu. Örtüşen pencereler aynı yavaşlığı 5 kez raporlar. Kalıp olmadan tek istekli bir ürün sayfası "en yavaş" çıkar. |

**Akış 2'nin cevabı: `/sepet`.** On akış koşusunun yazdığı 19 pencerenin 15'i dolu; bu 15 pencerenin hepsinde en yavaş yol `/sepet` (ortalama 199,2–250,2 ms). Kalan 4'ü, kazanan yolda en çok 24 olay olan kenar pencereler (üretici başlarken ya da geç veri atılırken oluşuyor). 14 günlük toplu veri aynı cevabı veriyor: `/sepet` ortalaması 229,5 ms, yolların ortancası 49,1 ms (~4,7 kat), 5 dk pencerelerin %95,1'inde en yavaş yol `/sepet`.

**Eşik 0,20.** Toplu verideki 2.874 adet 5 dk pencerede 5xx oranı p50 0,0574, p95 0,1045, p99 0,7596.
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

2 dk, kart koşulunda kaybı sıfırlayan **en kısa** watermark. Kart koşulundaki koşuda (w-kart) kaçan 0, en kötü olay→cevap 480 sn.

**Tablo 8.1 — Geç veri deneyi (her koşu 30.000 olay, watermark 2 dk)**

| Koşu | Geç oranı / en çok gecikme | >2 dk geç gelen | Kaçan (yazılan pencerelerde) | En kötü olay→cevap |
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

**Ortak cümlemiz:** S3'teki pencere sonuçlarında tam bir kez gösterdik (yeniden başlatma deneyleri r1, r2 ve Kafka durdurma deneyi); Elasticsearch dahil bütün hat için bu iddiayı kurmuyoruz — ES ile S3 ortak commit kullanmıyor.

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
| En kötü olay→cevap | 555,4 sn | 570 sn | 690 sn ❌ |

Yeniden başlayan iş checkpoint'ten devam ediyor (sonuçlar karşılaştırdığımız, yazılmış pencereler için):
- Commit edilmiş yığınları tekrar okumuyor, bu yüzden **kayıp yok**.
- Yarım yığını aynı aralıkla yeniden işliyor, ama yazma idempotent/atomik olduğu için **çift sayım yok**.
- **Bedeli gecikme:** biriken olaylar tek büyük yığında işleniyor.
- **İş kendiliğinden dönmüyor.** Üç deneyde de yeniden başlatmayı biz yaptık. Gerçek sistemde bir denetleyici gerekir (Kubernetes `restartPolicy`, YARN yeniden deneme).

## 8.7 Gecikme: kart sınırı 600 sn

Normal koşulda sonuç, pencere bitişinden 180 sn sonra yazılıyor (watermark 120 sn + tetik ve yığın süresi). En kötü olay→cevap 480 sn, sınırın altında.

Sınır iki durumda aşıldı:
- İş çöküp elle başlatıldığında (Kafka durdurma deneyi): 690 sn.
- Gecikme watermark'ı aştığında (10 dk geç veri): 900 sn.

İkisi de 11. bölümdeki kırılma noktaları.

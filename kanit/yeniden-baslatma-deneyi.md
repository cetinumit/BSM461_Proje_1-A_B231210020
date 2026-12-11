# Yeniden başlatma deneyi — iş ölünce ve yeniden başlayınca ne oluyor? (Z8, G11)

**Tarih:** 2026-12-11, zamanlar UTC. Bütün sayılar `kanit/olcumler.csv`'de (`z8_r1_*`, `z8_r2_*`, `z8_g12_*`).
**İlerleme günlükleri:** `kanit/akis-ilerleme-{r1,r2,g12}.jsonl`. **Özetler:** `kanit/akis-ozet-{r1,r2}.txt`.

## Düzenek

```
bash analiz/akis_deneyi.sh r1 web-loglari-r1 600 "" 240
```

1. Temiz konu açılır, akış işi başlar (`--cikti s3 --deney r1`), 40 sn sonra üretici başlar (50 olay/s, 600 sn).
2. Üretici başladıktan **240 sn** sonra akış işinin sürücü süreci `pkill -9` ile öldürülür. Bu, düzgün durma değil: Spark'a haber verilmiyor, `stop()` çağrılmıyor.
3. 60 sn beklenir. İş **aynı `--deney` adıyla**, yani aynı checkpoint ile yeniden başlatılır.
4. Üretici bu sırada hiç durmaz. Ölü iş süresince gelen olaylar Kafka'da birikir.
5. Sonunda `is/akis_ozet.py`, Kafka'nın tamamını okuyup akışın yazdığıyla pencere pencere karşılaştırır.

## Zaman çizelgesi (r1)

| UTC | Olay | Kaynak |
|---|---|---|
| 12:02:30 | batch 8 başladı (1.452 satır). `hata_orani` 12.360 ms'de bitti | `akis-ilerleme-r1.jsonl` |
| 12:02:55 | `kill -9`. 12:02:57'de "süreç kalmadı" | `olaylar.log` |
| 12:02:55–12:04:00 | İş yok. Üretici yazmaya devam ediyor (≈ 50 olay/s) | `uretici.log` |
| 12:03:57 | Aynı checkpoint ile yeniden başlatma | `olaylar.log` |
| 12:04:14 | İlk yığın: **batch 9, 5.310 satır** (normal ≈ 1.500). Ölü süre boyunca biriken olaylar tek yığında işlendi. `hata_orani` 20.343 ms | `akis-ilerleme-r1.jsonl` |
| 12:04:34 | batch 10, 901 satır. Normale döndü | `akis-ilerleme-r1.jsonl` |

Batch numaraları kesintisiz (8 → 9): yeniden başlayan iş, checkpoint'teki son tamamlanmış yığından (8) sonra devam etti.

**Not — ölüm anı:** `kill -9` 12:02:55'te geldi. batch 8'in en uzun sorgusu (`hata_orani`) 12:02:30 + 12,4 sn ≈ 12:02:42'de bitmişti. Sonraki tetik 12:03:00'teydi. Yani r1'de iş iki yığının **arasında** öldü. Yığının **ortasında** ölme durumunu r2 (aşağıda) ve G12 gösteriyor.

## Sonuç (r1)

| | Değer |
|---|---|
| Üreticinin gönderdiği | 30.000 |
| Kafka'daki mesaj (= temiz tekil 29.936 + kirli 64 + tekrar 63) | 30.063 |
| Kayan pencereler (10 pencere): beklenen ↔ sayılan | **89.727 ↔ 89.727**, pencere başına en büyük fark **0** |
| Sabit pencereler (2 pencere): beklenen ↔ sayılan | **18.141 ↔ 18.141**, kaçan **0** |
| 5xx oranı: beklenen ↔ akış, en büyük fark | 0,0 |
| Kirli: Kafka ↔ akış `kirli` | 64 ↔ 64 |
| Tekrar: Kafka ↔ Spark'ın düşürdüğü | 63 ↔ 63 |
| S3'te `hata_orani` parquet dosyası ↔ `_spark_metadata`'da kayıtlı | 30 ↔ 30 (kayıtsız dosya 0) |
| S3'te `kirli` parquet dosyası ↔ `_spark_metadata`'da kayıtlı | 63 ↔ 63 (kayıtsız dosya 0) |
| Gecikme: pencere bitişinden yazılmaya en çok / en kötü olay→cevap | 255,4 sn / 555,4 sn (kartın 600 sn sınırı içinde) |

Olay kaybı yok, çift sayım yok. Ölü kalınan ~65 sn'nin bedeli gecikme: en kötü olay→cevap 480 sn'den (g10) 555,4 sn'ye çıktı.

## Yığın ortasında `kill -9` (r2)

```
OLDUR_FAZ=6 bash analiz/akis_deneyi.sh r2 web-loglari-r2 600 "" 240
```

Spark'ın 30 sn'lik tetikleri saatin :00 ve :30 saniyelerine hizalı, bir yığın ≈ 8–10 sn sürüyor. `OLDUR_FAZ=6`, öldürmeyi bir tetikten 6 sn sonraya kaydırıyor.

| UTC | Olay |
|---|---|
| 12:26:30 | batch 9 (`hata_orani` 1.503 satır, 10.404 ms) tamamlandı |
| 12:27:00 | batch 10 başladı |
| **12:27:06** | **`kill -9`**: `hata_orani` ve `yavas_yol` batch 10'un ortasında |
| 12:28:09 | Aynı checkpoint ile yeniden başlatma (ölü süre 63 sn) |
| 12:28:31 | İlk yığın yine **batch 10**: 1.504 satır. Yarım kalan yığın aynı ofset aralığıyla yeniden işlendi |
| 12:29:00 | batch 11: 6.009 satır (ölü süre boyunca biriken). 12:29:30'dan sonra normal (≈ 1.500) |

`kirli` sorgusu (yığını ≈ 2–4 sn) batch 9'u kill'den önce bitirmişti. Yeniden başlayınca batch 10'dan, birikmiş 4.657 satırla devam etti. Her sorgu kendi checkpoint'inden.

| | r2 |
|---|---|
| Üretici / Kafka (= temiz tekil + kirli 63 + tekrar 58) | 30.000 / 30.058 |
| Kayan pencereler (10): beklenen ↔ sayılan | pencere başına en büyük fark **0** |
| Sabit pencerelerde kaçan | **0** |
| 5xx oranı farkı / yanlış / kaçan uyarı | 0,0 / 0 / 0 |
| Kirli: Kafka ↔ akış · tekrar: Kafka ↔ Spark | 63 ↔ 63 · 58 ↔ 58 |
| S3 `hata_orani` dosya ↔ `_spark_metadata` | 31 ↔ 31 (kayıtsız 0) |
| S3 `kirli` dosya ↔ `_spark_metadata` | 60 ↔ 60 (kayıtsız 0) |
| `_spark_metadata`'sız okuma (DuckDB glob): satır / farklı pencere | 10 / 10 (çift satır yok) |
| Gecikme: pencere bitişinden yazılmaya en çok / en kötü olay→cevap | 270 sn / 570 sn (600 sn sınırı içinde) |

Yığın ortasında ölmede de kayıp ve çift sayım yok. Yarım yığın yazma aşamasına gelmeden öldüğü için S3'te yetim dosya da kalmadı.

## Yığın ortasında hata ile durma (G12, Kafka kesintisi)

G12'de iş, `kirli` sorgusunun batch 6'sını yazarken Kafka'ya ulaşamayınca hata ile sonlandı (11:20:31–11:20:38). Bu bir **yarım yığın**. Bazı görevler bitmiş, bazıları yarıda kalmıştı.
- 11:22:49'da aynı checkpoint ile yeniden başlatıldı.
- İlk yığın, `hata_orani` ve `kirli` için yine **batch 6** oldu (1.503 satır, çökmeden önce planlanan yığınla aynı ofset aralığı). Spark, ofset günlüğüne yazdığı ama commit etmediği yığını aynı aralıkla yeniden işledi.
- `yavas_yol` sorgusu ise batch 6'yı çökmeden önce (11:19:30) bitirmişti. Yeniden başlayınca batch 7'den devam etti. Her sorgunun kendi checkpoint'i var, her biri kendi kaldığı yerden sürüyor.
- Sonuç: kayan pencerelerde 81.987 ↔ 81.987, fark 0. Sabit pencerelerde kaçan 0. Ayrıntı: `kanit/kirilma-deneyi-kafka.md`.

## Neden kayıp ya da çift sayım yok? (teslim garantisi)

1. **Ofsetler checkpoint'te.** Her yığının ofset aralığı önce `offsets/N`'e yazılır, yığın bitince `commits/N`'e. Yeniden başlayan iş:
   - Son commit edilmiş yığından sonrasını okur, bu yüzden **kayıp yok**.
   - Commit edilmemiş yığını aynı aralıkla yeniden işler. Bu **en az bir kez okuma** demek.
2. **Durumlu operatörlerin durumu checkpoint'te.** Pencere toplamları ve tekilleştirme durumu her yığın sonunda `state/` altına yazılır. Yeniden başlayan iş yarım pencereleri kaldığı yerden sürdürür. g12 günlüğündeki "state for version 6 … Reading snapshot file and delta files" satırı bunu gösteriyor.
3. **Yazma idempotent / atomik:**
   - Parquet dosya hedefi (`hata_orani`, `kirli`) bir yığının dosyalarını `_spark_metadata/N` kaydı yazılınca görünür kılar. Aynı N ikinci kez işlenirse kayıt zaten vardır ve yığın atlanır.
   - `yavas_yol` (foreachBatch) her yığını `batch_id=N` klasörüne `overwrite` ile yazar.
   - Elasticsearch'e `_id = deney|pencere` ile yazılır (bu deneylerde ES'ye yazılmadı).

   Yeniden işleme sonucu değiştirmiyor.
4. **Mantıksal tekrarlar** (üreticinin bilerek gönderdiği) `dropDuplicatesWithinWatermark(8 alan)` ile düşüyor: 63 ↔ 63.

**Sonuç:** S3'teki pencere sonuçlarında tam bir kez gösterdik (r1, r2, G12 deneyleri); Elasticsearch dahil bütün hat için bu iddiayı kurmuyoruz — ES ile S3 ortak commit kullanmıyor. Üç deney: yığınlar arasında `kill -9` (r1), yığın ortasında `kill -9` (r2), yığın ortasında Kafka hatası (g12). Kafka'dan okuma en az bir kez, ama S3'e yazma idempotent/atomik olduğu için S3'teki sonuç bir kez. Bu deneyler `--es` olmadan yapıldı. ES'ye yazma idempotent (`_id`) ama deneyle doğrulanmadı.

**Sınırlar:**
- `_spark_metadata`'yı okumayan bir okuyucu (ör. S3 klasörünü doğrudan glob'layan DuckDB) yarım kalmış bir yığının dosyalarını görebilir. r1 ve r2'de böyle dosya oluşmadı (kayıtsız 0). r2'de iş, yığın dosyaları yazmaya başlamadan öldü. Yazma sırasında ölseydi kayıtsız dosya kalabilirdi. Bunu denemedik.
- Checkpoint silinir ya da `--deney` adı değişirse iş `earliest`'ten baştan okur. Her şey yeniden sayılır ve eski çıktının yanına yazılır (çift sayım).
- Kod değişip sorgu yapısı değişirse checkpoint kullanılamaz.

# Yeniden başlatma deneyi — iş ölünce ve yeniden başlayınca ne oluyor? (Z8, G11)

**Tarih:** 2026-12-11, zamanlar UTC. Bütün sayılar `kanit/olcumler.csv`'de (`z8_r1_*`, `z8_g12_*`).
**İlerleme günlükleri:** `kanit/akis-ilerleme-r1.jsonl`, `kanit/akis-ilerleme-g12.jsonl`. **Özet:** `kanit/akis-ozet-r1.txt`.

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

**Not — ölüm anı:** `kill -9` 12:02:55'te geldi. batch 8'in en uzun sorgusu (`hata_orani`) 12:02:30 + 12,4 sn ≈ 12:02:42'de bitmişti. Sonraki tetik 12:03:00'teydi. Yani r1'de iş iki yığının **arasında** öldü. Yığının **ortasında** ölme durumunu G12 gösteriyor (aşağıda). Planlanmış bir zamanlamayla ikinci bir deney (r2) de var.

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

## Yığın ortasında ölme (G12, Kafka kesintisi)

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
   - Elasticsearch'e `_id = deney|pencere` ile yazılır.

   Yeniden işleme sonucu değiştirmiyor.
4. **Mantıksal tekrarlar** (üreticinin bilerek gönderdiği) `dropDuplicatesWithinWatermark(8 alan)` ile düşüyor: 63 ↔ 63.

**Sonuç: çıktı için tam bir kez.** İki deney de bunu gösteriyor: yığın arasında `kill -9` (r1) ve yığın ortasında hata (g12). Kafka'dan okuma en az bir kez, ama yazma tarafı idempotent olduğu için sonuç bir kez.

**Sınırlar:**
- `_spark_metadata`'yı okumayan bir okuyucu (ör. S3 klasörünü doğrudan glob'layan DuckDB) yarım kalmış bir yığının dosyalarını görebilir. Bizim r1'de böyle dosya oluşmadı (kayıtsız 0), ama yığın ortasında ölmede oluşabilir.
- Checkpoint silinir ya da `--deney` adı değişirse iş `earliest`'ten baştan okur. Her şey yeniden sayılır ve eski çıktının yanına yazılır (çift sayım).
- Kod değişip sorgu yapısı değişirse checkpoint kullanılamaz.

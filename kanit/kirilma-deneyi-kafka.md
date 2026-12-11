# Kırılma deneyi 1 — Kafka durursa ne olur? (Z11, G12)

**Tarih:** 2026-12-11, zamanlar UTC · **Deney adı:** `g12` · **Ham günlük:** `kanit/kirilma-deneyi-kafka.log` ·
**Akış işi ilerleme günlüğü:** `kanit/akis-ilerleme-g12.jsonl` · **Çıktı özeti:** `kanit/kirilma-deneyi-kafka-cikti.txt` ·
Bütün sayılar `kanit/olcumler.csv`'de (`z11_*` ve `z8_g12_*` satırları).

## Düzenek

| | |
|---|---|
| Konu | `web-loglari`, 6 bölüm, RF 1 (temiz açıldı: `analiz/konu_sifirla.py`) |
| Akış işi | `is/akis_log.py --cikti s3 --deney g12` (watermark 2 dk, tetik 30 sn, checkpoint `s3a://islenmis/_checkpoint/log/g12/`) |
| Üretici | `uretici.py --grup B231210020 --sablon log --hiz 50 --sure 600` (acks=all, idempotent) |
| Tetikleyici | Üretici başladıktan 180 sn sonra `docker compose stop kafka`, 60 sn bekle, `docker compose start kafka` |
| Betik | `bash analiz/kirilma_kafka.sh g12` (her satır UTC zaman damgalı) |

## Zaman çizelgesi (günlükten)

| UTC | Ne oldu | Neye bakınca gördük |
|---|---|---|
| 11:16:30 | Üretici başladı (50 olay/s) | `uretici.log` |
| 11:19:31 | `docker compose stop kafka` | `olaylar.log` |
| 11:19:31 | Üretici: `Disconnected (after 180231ms in state UP)`, ardından `Connect … failed: Connection refused` ve `Failed to resolve 'kafka:29092'` | `uretici.log` (librdkafka `FAIL` satırları, toplam 7) |
| 11:19:33 | Kafka kapsayıcısı durdu | `Container bsm461-kafka Stopped` |
| 11:19:31–11:20:33 | Üretici **durmadı**: "… olay gönderildi" sayacı her 10 sn'de 500 artmaya devam etti (9.000 → 12.000). Mesajlar librdkafka'nın bellek kuyruğunda bekledi. | `uretici.log` |
| 11:20:31 | Akış işi: `TimeoutException: Timeout of 60000ms expired before the position for partition web-loglari-0 could be determined` → `kirli` sorgusu hata ile sonlandı | `akis.log` (`ERROR MicroBatchExecution: Query kirli … terminated with error`) |
| 11:20:33 | `docker compose start kafka` | `olaylar.log` |
| 11:20:38 | Akış işinin tamamı durdu (tasarım gereği bir sorgu düşünce iş bütün sorguları durdurup çıkıyor) | `akis.log`: `✗ kirli: Job aborted …` |
| 11:20:48 | Üreticinin son `Connection refused` satırı. Bundan sonra hata yok, kuyruk boşaldı | `uretici.log` |
| 11:20:59 | Kafka `healthy` | `docker inspect … Health.Status` |
| 11:22:49 | Akış işi **elle** aynı checkpoint ile yeniden başlatıldı | `olaylar.log` |
| 11:23:02 | İlk yığın (batch 6, kesinti öncesinden yarım kalan yığın yeniden işlendi) | `akis-ilerleme-g12.jsonl` |
| 11:23:30 | Birikmiş yığın: **11.976 satır, 6.220 ms** (normal yığın ≈ 1.502 satır) | `akis-ilerleme-g12.jsonl` batch 7 |
| 11:26:32 | Üretici normal bitti: `✓ toplam 30.000 olay` | `uretici.log` |

## Ölçülen süreler

| Ölçü | Değer |
|---|---|
| Kafka kapalı (Stopped → Started) | 61 sn |
| `start`'tan `healthy`'ye | 26 sn |
| Kafka'ya erişilemeyen toplam süre (stop komutu → healthy) | 88 sn |
| Akış işinin çökmesi (stop → TimeoutException) | 60 sn (= Kafka istemcisinin `default.api.timeout.ms` varsayılanı) |
| Çöküşten elle yeniden başlatmaya | 131 sn |
| Yeniden başlatmadan ilk yığına | 13 sn |
| Birikmiş yığının işlenmesi | 11.976 satır, 6.220 ms |

## Kayıp ve çift sayım

| | Değer |
|---|---|
| Üreticinin gönderdiği (`✓ toplam`, tekrarlar hariç) | 30.000 |
| Kafka'daki mesaj | 30.057 (= 30.000 + 57 üretici tekrarı) |
| Kirli (Kafka ↔ akış `kirli` çıktısı) | 63 ↔ 63 |
| Kayan pencereler (10 pencere, 11:10–11:24 arası; kesinti dakikasını kapsayanlar dahil): beklenen ↔ sayılan | 81.987 ↔ 81.987, pencere başına en büyük fark **0** |
| Sabit pencereler (2 pencere): beklenen ↔ sayılan | 10.405 ↔ 10.405, kaçan **0** |
| 2 dk'dan geç gelen (watermark'ın atacağı) | 0 |

"Beklenen" = Kafka'nın tamamı toplu okunup aynı temizlik + tekilleştirmeden geçirildiğinde pencereye düşen olay (`is/akis_ozet.py`).

Sonuç: Bu kesintide **olay kaybolmadı ve çift sayılmadı**.
- **Üretici:** Mesajları kuyrukta tuttu. Kafka dönünce gönderdi. Idempotent üretici sayesinde yeniden denemeler çift kayıt yaratmadı.
- **Akış işi:** Yeniden başlatılınca checkpoint'teki ofsetten devam etti ve yarım kalan yığını yeniden işledi. Parquet hedefinin commit günlüğü (`_spark_metadata`) ve foreachBatch'in batch_id'ye göre overwrite yazması bu yeniden işlemenin sonucu ikinci kez değiştirmesini önledi.
- Not: ilerleme günlüğündeki `numDroppedDuplicateRows` toplamı 51, Kafka'daki tekrar 57. Çöken çalıştırmanın yarım yığınının sayaçları günlüğe yazılamadı. Çıktıda çift sayım olmadığını kayan pencere karşılaştırması (fark 0) doğrudan gösteriyor.

## Bedel: gecikme sınırı aşıldı

| | Normal koşu (g10) | Kesintili koşu (g12) |
|---|---|---|
| Sonucun pencere bitişinden sonra yazılması: en az / medyan / en çok | 180 / 180 / 180 sn | 180 / 180 / **390** sn |
| En kötü durum olay → cevap (yazılma − pencere başlangıcı) | 480 sn | **690 sn** |
| Senaryo kartı sınırı | 600 sn | 600 sn → **aşıldı** |

Kesinti 88 sn sürdü ama sonuç 210 sn gecikti, çünkü akış işi çöktü ve elle başlatılana kadar (131 sn) hiçbir şey işlenmedi.
Kayıp yok, ama "uyarı en geç 600 sn'de" koşulu bu kesintide sağlanmadı.

## Neden böyle oldu?

1. **Tek Kafka düğümü, RF 1.** Düğüm durunca konunun hiçbir kopyası erişilebilir değil. Üretici de tüketici de bekliyor.
2. **Üretici kuyruğu kaybı önledi, ama sınırlı.** librdkafka gönderilemeyen mesajları bellekte tutuyor. Bu kuyruğun bir zaman sınırı ve bir boyut sınırı var. Kesinti bu sınırları aşarsa mesajlar "Message timed out" ile düşer. Bu deneyde 88 sn'lik kesinti sınırın altında kaldı. Daha uzun kesintiyi denemedik.
   - Zaman sınırı: `message.timeout.ms`. librdkafka varsayılanı 300 sn; üretici bunu değiştirmiyor.
   - Boyut sınırı: `queue.buffering.max.messages`.
3. **Spark Kafka kaynağı 60 sn'den uzun kesintiye dayanmıyor.** Ofset sorgusu `default.api.timeout.ms` (60 sn) dolunca görev hata veriyor. Görev yeniden denenmiyor: `local[*]` kipinde `spark.task.maxFailures` = 1, günlükte "failed 1 times; aborting job". Sorgu sonlanıyor ve kendi kendine yeniden başlamıyor. Kesinti 60 sn'den kısa olsaydı iş büyük olasılıkla ayakta kalırdı. Bu deneyde kesinti (Stopped→Started 61 sn) sınırın hemen üstündeydi.

## Gerçek sistemde ne yapardık?

| Sorun | Önlem |
|---|---|
| Tek broker | 3 broker, `replication.factor=3`, `min.insync.replicas=2`, üretici `acks=all`. Bir broker ölünce lider başka kopyaya geçer, yazma/okuma kesilmez. |
| Üretici kuyruğunun taşması / zaman aşımı | `delivery.timeout.ms` / `message.timeout.ms` kesinti bütçesine göre (ör. 10 dk), kuyruk boyutu tepe yük × kesinti süresine göre. Gönderilemeyen mesajlar için teslim geri çağrısında (delivery callback) sayaç + alarm. Gerekirse yerel diske yedek (dead-letter). |
| Akış işinin kendiliğinden dönmemesi | İşi bir denetleyici altında çalıştırmak (Kubernetes `restartPolicy: Always`, YARN/`spark.yarn.maxAppAttempts`, Databricks job retry). Checkpoint sayesinde yeniden başlatma güvenli: bu deneyde kayıp/çift sayım 0. Kaynakta `kafka.default.api.timeout.ms` değerini kısa kesintilere dayanacak kadar artırmak. |
| Gecikme sınırının sessizce aşılması | İzleme: Spark `StreamingQueryListener` ile son yığın zamanı / `inputRowsPerSecond` metrikleri ve tüketici gecikmesi (consumer lag) için alarm (ör. Prometheus + Alertmanager). Bu deneyde kesintiyi ancak günlüğe bakarak fark ettik. |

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
| `ip` | 2.000 | %17,39 `[z3_ip_en_buyuk_pay]` | 2,224 `[z3_ip_en_dolu_ort]` | 0 |
| `yol` | 1.011 | %5,22 `[z3_yol_en_buyuk_pay]` | 1,658 `[z3_yol_en_dolu_ort]` | 0 |
| `saat` (UTC) | 24 | %8,01 `[z3_saat_en_buyuk_pay]` | 1,908 `[z3_saat_en_dolu_ort]` | 1 `[z3_saat_bos_bolum]` |
| `tarih` | 2 | %50,0 `[z3_tarih_en_buyuk_pay]` | 4,0 `[z3_tarih_en_dolu_ort]` | 6 `[z3_tarih_bos_bolum]` |
| `ip` + tuz (8) | 13.548 | %2,23 `[z3_ip_tuzlu_en_buyuk_pay]` | 1,352 `[z3_ip_tuzlu_en_dolu_ort]` | 0 |

**Sıcak nokta var.** Tek bir IP (10.124.113.62) olayların %17,39'unu üretiyor. En sık 10 IP'nin payı %46,43 `[toplu_ilk10_ip_payi]`. Bu IP'lerin hepsi `ip_bilgisi.csv`'de `veri-merkezi` (bkz. `analiz/veri_sozlugu.md` §3.1). Bunlar insan kullanıcı değil, bot ya da tarayıcı. `ip` anahtarıyla 8 bölümde en dolu bölüm ortalamanın 2,2 katı. Paralel bir işte bu bölümü işleyen görev, diğerlerinin iki katı sürer.

**Çözüm: tuzlama (önce / sonra).** Anahtar `ip + "#" + tuz` yapıldı. Tuz 0–7, satırın kendi alanlarının hash'inden üretiliyor, yani her çalıştırmada aynı. En büyük anahtarın payı %17,39'dan %2,23'e, en dolu ÷ ortalama 2,224'ten 1,352'ye indi. Bedeli: aynı IP'nin satırları 8 parçaya dağılıyor. IP başına bir toplama (ör. IP başına istek sayısı) iki aşamalı yapılmalı: önce `ip+tuz`'a göre kısmi toplam, sonra `ip`'ye göre birleştirme.

`tarih` aday olarak kötü. Toplu veride yalnızca 2 gün var, 8 bölümün 6'sı boş kalıyor. Ama tarih, S3'teki **dosya düzeni** (Parquet `partitionBy("tarih")`, 5. bölümdeki dosya düzeni kararı) için doğru anahtar. Sorgular tarih aralığıyla süzülür ve bölüm budama (partition pruning) çalışır. Paralel işlem dengesi ile dosya düzeni ayrı kararlar.

## 6.2 Kafka konusunun bölümlenmesi

Üretici mesaj anahtarı olarak `ip` kullanıyor (`araclar/uretici.py:294`) ve üreticiyi değiştirmedik. Üretici confluent_kafka (librdkafka) kullandığı için bölüm `crc32(ip) % bölüm_sayısı` ile seçiliyor. Önce Java istemcisinin murmur2 formülünü varsaydık: eski konudaki 1.054 mesajın yalnız 278'i tuttu. crc32 ile 3.007 mesajın 3.007'si tuttu `[z8_bolumleyici_dogrulama]`.

**Tablo 6.2 — Bölüm sayısına göre Kafka'daki dengesizlik (crc32(ip) % n, 200.000 toplu olayın ip'leri)**

| Bölüm sayısı | 1 | 3 | 6 | 8 | 12 |
|---|---|---|---|---|---|
| En dolu ÷ ortalama | 1,000 | 1,174 | 1,418 | 1,798 | 2,501 |
| Kaynak | `[z8_kafka_1bolum_en_dolu_ort]` | `[z8_kafka_3bolum_en_dolu_ort]` | `[z8_kafka_6bolum_en_dolu_ort]` | `[z8_kafka_8bolum_en_dolu_ort]` | `[z8_kafka_12bolum_en_dolu_ort]` |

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
| Satır | 200.000 | 199.598 (402 tekrar `[z3_tekrar_fazlasi]`) |
| 5xx sayısı | 13.209 `[z3_5xx_dedupsuz]` | 13.176 `[z3_5xx_dedupli]` |
| 5xx oranı | %6,6045 `[z3_5xx_orani_dedupsuz]` | %6,6013 `[z3_5xx_orani_dedupli]` |
| En çok 5xx üreten yol | /static/logo.png 720 | /static/logo.png 716 |

- **Toplu tarafta:** Oran ve sıralama neredeyse değişmiyor. Ama mutlak sayılar değişiyor (33 fazladan 5xx). Sayım ya da faturalama gibi bir soruda bu fark hata olurdu.
- **Akışta:** `dropDuplicatesWithinWatermark(8 alan)` kullanılıyor. İlk akış koşusunda (kart koşulu, 12 dk) Kafka'daki 65 tekrarın 65'i düşürüldü `[z8_g10_kafka_tekrar]`, `[z8_g10_spark_tekrar_dusen]`.
- **Zayıflık:** Aynı milisaniyede bütün alanları aynı olan iki gerçek istek tek sayılır. Gerçek sistemde üretici her isteğe bir `istek_id` (UUID) eklemeli ve tekilleştirme ona göre yapılmalı.

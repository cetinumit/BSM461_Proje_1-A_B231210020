# 5. Depolama: biçim, nesne deposu, tablo biçimi (Z2, Z4, Z7)

> Sayıların kaynağı `kanit/olcumler.csv`; köşeli parantez ölçüm adıdır.
> Kod: `is/bicim_olcum.py`, `is/dosya_duzeni.py`, `is/delta_deneyi.py`.
> Veri: grup B231210020'un 14 günlük toplu verisi, 3.000.000 satır. Süreler beşer çalıştırmanın ortalamasıdır; ısınma turu sayılmadı, çalışma sırası her turda karıştırıldı.

## 5.1 Dosya biçimi (Z2): JSON mu, Parquet mi?

Aynı 3.000.000 satırı, temizlik yapmadan, JSON'dan üç ayrı sıkıştırmayla Parquet'e çevirdik. Satırlar aynı olduğu için fark yalnızca biçimden geliyor.

**Tablo 5.1. Biçim ve kodek karşılaştırması**

| Biçim | Boyut | JSON'a göre | 5xx sorgusu (2 sütun) | Tamamını okuma (8 sütun) |
|---|---:|---:|---:|---:|
| JSON | 540,0 MB `[z2_json_boyut]` | 1 kat | 0,593 sn | 0,889 sn |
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
| Dosya sayısı `[z4_*_dosya_sayisi]` | 112 | **14** | 8 kat az |
| Ortalama dosya `[z4_*_ort_dosya]` | 0,607 MB | **4,336 MB** | |
| Toplam boyut `[z4_*_toplam]` | 68,0 MB | **60,7 MB** | %11 küçük |
| Klasörü listeleme `[z4_*_listeleme_sure]` | 0,035 sn | **0,008 sn** | 4,4 kat hızlı |
| Sorgu `[z4_*_sorgu_sure]` | 0,338 sn | **0,149 sn** | 2,3 kat hızlı |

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
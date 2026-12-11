# Geç veri (watermark) deneyi — Z8 (G11)

**Tarih:** 2026-12-11, zamanlar UTC · Bütün sayılar `kanit/olcumler.csv`'de (`z8_w-kart_*`, `z8_w-gec30_*`, `z8_w-gec30-10dk_*`).
**Çıktı özetleri:** `kanit/akis-ozet-<deney>.txt` · **İlerleme günlükleri:** `kanit/akis-ilerleme-<deney>.jsonl`.

## Düzenek

Üç koşu aynı anda (11:38–11:53), her biri kendi temiz konusunda ve kendi checkpoint'iyle. Akış işi değişmedi: watermark 2 dk, `dropDuplicatesWithinWatermark`, 5 dk / 1 dk kayan pencere, tetik 30 sn.

```
bash analiz/akis_deneyi.sh w-kart        web-loglari-w1 600 ""
bash analiz/akis_deneyi.sh w-gec30       web-loglari-w2 600 "--gec-orani 0.3"
bash analiz/akis_deneyi.sh w-gec30-10dk  web-loglari-w3 600 "--gec-orani 0.3 --gec-en-fazla-dk 10"
```

- Üretici 50 olay/s, 600 sn, 30.000 olay.
- Geç olayın gecikmesi üreticide `uniform(30 sn, en_fazla)` (`araclar/uretici.py:288`).
- Kartın varsayılanı: %1, en fazla 2 dk.

**Ölçme yöntemi (`is/akis_ozet.py`).** Kafka'daki konunun tamamı toplu okunur ve akış işiyle aynı temizlik ve tekilleştirmeden geçirilir. Bu, her pencereye düşmesi gereken olay sayısını ("beklenen") verir. Akış işinin yazdığı sayı ("sayılan") ile karşılaştırılır. Aradaki fark, watermark'ın attığı olaylardır.

## Gönderilen ↔ Kafka ↔ çıktı: neden Kafka'da gönderilenden fazla mesaj var?

| | w-kart | w-gec30 | w-gec30-10dk |
|---|---|---|---|
| Üreticinin gönderdiği (`✓ toplam`) | 30.000 | 30.000 | 30.000 |
| Kafka'daki mesaj | 30.060 | 30.064 | 30.066 |
| − üreticinin bilerek gönderdiği tekrar (8 alanın hepsi aynı) | 60 | 64 | 66 |
| − kirli (eksik alan / boş değer) → `kirli/` çıktısına | 63 | 54 | 52 |
| = sayılabilecek temiz, tekil olay | 29.937 | 29.946 | 29.948 |
| Spark'ın tekilleştirmede düşürdüğü tekrar | 60 | 64 | 52 |

- Kafka'da gönderilenden fazla mesaj var, çünkü üretici tekrarları ayrı mesaj olarak yazıyor. Tekilleştirmesiz bir sayım çıktıyı gönderilenden **fazla** gösterirdi.
- Hesap her koşuda kapanıyor: temiz tekil + kirli = 30.000, temiz tekil + kirli + tekrar = Kafka.
- w-gec30-10dk'da Spark 66 tekrarın yalnız 52'sini "tekrar" olarak saydı. Büyük olasılıkla geri kalanların bir kopyası watermark'ın gerisinde kaldığı için tekrar kontrolüne gelmeden atıldı (olay olay doğrulamadık).
- "Sayılan" toplamları yalnızca yazılmış pencereleri kapsıyor. Üretici durunca olay zamanı ilerlemiyor, watermark da ilerlemiyor, bu yüzden son ~7 dk'nın pencereleri append kipinde hiç yazılmıyor (bkz. `kanit/akis-ornek-cikti.txt`). Karşılaştırma bu yüzden pencere pencere yapıldı.

## Sonuçlar

**Tablo — geç veri oranına göre watermark kaybı (watermark 2 dk)**

| | w-kart (kart: %1, ≤2 dk) | w-gec30 (%30, ≤2 dk) | w-gec30-10dk (%30, ≤10 dk) |
|---|---|---|---|
| Kafka'da ≥30 sn geç gelen | 273 | 8.945 | 8.878 |
| Kafka'da >120 sn geç gelen | 0 | 0 | **7.410** |
| Spark'ın watermark ile attığı (tekilleştirme operatörü) | 0 | 0 | **6.161** |
| Sabit pencereler: beklenen → sayılan | 17.153 → 17.153 | 18.193 → 18.193 | 20.199 → 14.143 |
| **Kaçan (watermark kaybı)** | **0 (%0)** | **0 (%0)** | **6.056 (%29,98)** |
| Kayan pencerelerde pencere başına en büyük fark | 0 | 0 | 3.162 olay |
| Kayan pencerelerde oran farkı (beklenen ↔ akış) en çok | 0,0 | 0,0 | 0,0418 |
| Sonucun pencere bitişinden sonra yazılması, en çok | 180 sn | 180 sn | 600 sn |
| En kötü durum olay → cevap | 480 sn | 480 sn | **900 sn** |
| Yanlış / kaçan uyarı (eşik 0,20) | 0 / 0 | 0 / 0 | 0 / 0 |

### Okuma

1. **Gecikme watermark'ın içinde kaldıkça oranın bir önemi yok.** Geç veri oranını %1'den %30'a çıkarmak (w-kart → w-gec30) hiçbir olay kaybettirmedi. Gecikme en fazla 2 dk olduğu sürece watermark (en büyük olay zamanı − 2 dk) bütün geç olayları bekliyor. Belirleyici olan oran değil, **gecikmenin dağılımı**.

2. **Gecikme watermark'ı aşınca kayıp, aşan olay kadar.** w-gec30-10dk'da olayların 7.410'u 2 dk'dan geç geldi. Spark bunların 6.161'ini watermark'ın gerisinde kaldığı için attı. Yazılan pencerelerde kayıp %29,98. Kartın kayıp sınırı %1, yani kartın dışındaki bu koşulda sınır **30 kat** aşılıyor.
   - 7.410 ile 6.161 neden farklı? Watermark her yığında bir önceki yığının en büyük olay zamanından hesaplanıyor ve 30 sn'lik tetik adımıyla ilerliyor. Bu yüzden 2 dk'yı az aşan olayların bir kısmı hâlâ içeri giriyor. Bunu olay olay ayrıca ölçmedik.
   - 6.161 ile 6.056 neden farklı? Kaçan sayısı yalnızca iş bitene kadar yazılmış 4 sabit pencerede sayılıyor.

3. **Kayıp, uyarının doğruluğunu da bozuyor.** Atılan olaylar 5xx oranını pencere başına 0,0418'e kadar kaydırdı.
   - 11:26 penceresinde gerçek oran 0,2308 (156 olay). Akışın gördüğü 109 olayla oran 0,2018 çıktı.
   - Uyarı yine de çalıştı (0,2018 > 0,20), ama kıl payı.
   - Biraz daha kayıp olsaydı bu uyarı **kaçardı**.

4. **Geç veri gecikmeyi de uzatıyor.** 10 dk geç gelen olaylar, işin zaten geçtiği eski pencereleri yeniden açıyor. Ama bu pencereler watermark ilerleyince ancak yazılabiliyor. En kötü olay→cevap süresi 480 sn'den 900 sn'ye çıktı (kartın 600 sn sınırı aşıldı).

## Watermark süresinin gerekçesi (2 dk) ve alternatif

Watermark hem kartın geç veri sınırına hem de uyarı süresine dayanıyor:

| Watermark | Kart koşulunda (≤2 dk geç) kayıp | En kötü olay→cevap (5 dk pencere + watermark + tetik/yazma payı) | Kartın 600 sn sınırı |
|---|---|---|---|
| **2 dk (seçilen)** | **0** (w-kart, ölçüldü) | **480 sn** (ölçüldü) | ✅ 120 sn pay |
| 10 dk (10 dk gecikmeyi yakalamak için) | 0 olurdu | ≈ 300 + 600 + 60 = 960 sn (hesap, ölçülmedi) | ❌ |
| 1 dk | kart koşulunda 1–2 dk geç olaylar atılırdı | ≈ 420 sn (hesap) | ✅ |

Kart "%1'i en fazla 2 dk geç" diyor. 2 dk, kart koşulunda kaybı sıfırlayan **en kısa** watermark. Daha kısası kaybı %1'e yaklaştırır, daha uzunu 600 sn sınırını tehdit eder. Kart dışı bir koşulda (gecikme 10 dk) iki hedef çelişiyor: ya kayıp (%30) ya da gecikme (>600 sn). Biz **gecikmeden yana** seçtik, çünkü uyarı geç gelirse işe yaramaz. Gerçek sistemde geç olayları atmak yerine ayrı bir yan çıkışa yazar, toplu hatta düzeltirdik (bkz. 11. bölüm).

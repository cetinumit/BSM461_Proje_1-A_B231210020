# Uyarı gösterimi — ⚠️ GÖSTERİM AMAÇLI, DÜŞÜK EŞİK

> **Bu dosyadaki `uyari-demo` ve `uyari-demo2` koşuları gerçek eşikle (0,20) yapılmadı.** Amaç yalnızca uyarı yolunun çalıştığını göstermek: oran hesaplanıyor, eşikle karşılaştırılıyor, `uyari=true` S3'e yazılıyor.
> Bu koşuların sayıları raporda gerçek eşikli sonuçlarla **karıştırılmamalı**. Ölçüm adları `z8_uyari-demo_*`, `z8_uyari-demo2_*`.

**Neden gerekli?** Gerçek eşik 0,20 (K17). Toplu veride bu eşiği aşan pencerelerin 48/51'i büyük 5xx patlamasında. Eşik hesabında kullandığımız iki günde (12-09, 12-10) patlama 05:00–05:20 UTC'deydi; 14 günlük veride patlama her gün bir saat sürüyor ama saati değişiyor (7.2). Üretici olay zamanını "şimdi" olarak verdiği için patlama ancak kendi saatinde canlı akışa düşer, ve o saati önceden bilemiyoruz. Bu yüzden gerçek eşikle patlamayı canlı göstermek **mümkün olmadı**.

## Gerçek eşikle görülen uyarı (gösterim değil)

`es1` koşusu (gerçek eşik 0,20, `--es`), 12:06–12:11 penceresinde uyarı verdi:
- 281 olay, oran **0,2456** (`z8_es1_uyari_penceresi_*`).
- Kafka'nın tamamından hesaplanan oran da 0,2456: yanlış uyarı değil (`z8_es1_yanlis_uyari` = 0).
- Uyarı ES'de de görünüyor: `akis-5xx` indeksinde `_id = es1|2026-12-11T12:06:00Z`, `uyari: true`.

`r2` koşusunda da (gerçek eşik 0,20) bir uyarı var: 12:16–12:21 penceresi, **2 olay**, oran 0,5 (`z8_r2_uyari_penceresi_olay`). Kafka'dan beklenen oran da 0,5.

İki uyarı da üretici başlarken oluşan **düşük hacimli kenar pencereler** (normal pencere ≈ 15.000 olay). Teknik olarak doğrular: oran gerçekten eşiğin üstünde, akışın hesabı Kafka'nın tamamıyla aynı. Ama işletme açısından anlamsızlar. Gerçek sistemde "pencerede en az N olay" koşulu gerekir (bkz. 8.1). Toplu verideki 3 gece penceresi (52–59 olay) de aynı sorunu gösteriyor.

## Gösterim 1 — eşik 0,10 (≈ toplu p95 0,1045)

```
bash analiz/akis_deneyi.sh uyari-demo web-loglari-u1 300 "" 0 <klasör> "--esik 0.10"
```

| | Değer |
|---|---|
| Üretici | 50 olay/s, 300 sn, 15.000 olay |
| Yazılan kayan pencere | 4 |
| En yüksek 5xx oranı | 0,0407 |
| Uyarı | **0 pencere** |
| Beklenen (Kafka) ↔ akış oranı farkı | 0,0 (yanlış / kaçan uyarı 0) |

**Uyarı çıkmadı.** Bu 5 dakikada canlı akışın 5xx oranı toplu verinin p95'inin çok altında kaldı. Toplu verinin p95'i, dağılımın gündüz/gece ve patlama dönemlerinin hepsini içeriyor. 5 dakikalık bir gündüz kesitinde bu düzey aşılmıyor.

## Gösterim 2 — eşik 0,05 (toplu p50 0,0574'ün altında)

```
bash analiz/akis_deneyi.sh uyari-demo2 web-loglari-u2 300 "" 0 <klasör> "--esik 0.05"
```

| | Değer |
|---|---|
| Yazılan kayan pencere | 4 (oranlar 0,0 · 0,0283 · 0,038 · 0,0407) |
| Uyarı | **0 pencere** |
| Yanlış / kaçan uyarı | 0 / 0 |

**Yine uyarı çıkmadı.** Üretici grup kodundan tohumlandığı için her 5 dakikalık koşu aynı olay dizisiyle başlıyor. Gösterim 1 ile gösterim 2'nin pencere oranları neredeyse aynı (en yüksek ikisinde de 0,0407).

## Sonuç

- Düşük eşikli iki gösterim de uyarı üretmedi. Eşiği gözlenen orandan (≈ 0,04) daha aşağı çekmek, eşiği veriye göre ayarlamak olurdu. Üçüncü bir gösterim yapmadık.
- Uyarı yolunun çalıştığının kanıtı **gerçek eşikle** iki koşudan geliyor (es1, r2):
  1. Oran eşiği aşınca `uyari=true` yazılıyor, hem S3'e hem ES'ye (`akis-5xx`).
  2. Kafka'nın tamamıyla karşılaştırmada hiçbir koşuda yanlış ya da kaçan uyarı yok (`z8_*_yanlis_uyari`, `z8_*_kacan_uyari`, 9 koşunun hepsinde 0).
- Asıl soru, büyük patlamada uyarının kaç saniyede çıktığı. Bu canlı ölçülmedi.
  - **Nasıl yapılırdı:** akış işini ve üreticiyi bir gün boyunca açık bırakmak. Patlama saati değiştiği için belirli bir saatte başlatmak yetmez.
  - Alternatif olarak üreticiye bir "saat kaydırma" seçeneği eklemek. Bu, üreticiyi değiştirmek demek, plan gereği önce sorulmalı.

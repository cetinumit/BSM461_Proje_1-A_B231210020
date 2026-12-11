# 9b. Arama ve pano: Elasticsearch + Kibana (Z9)

> Ayrıntı ve ölçüm adları: Ek A.7. Tam istek/yanıtlar: `kanit/es-sorgular.md`. Kod: `is/es_mapping.json`, `is/es_yukle.py`, `is/es_sorgu_olcum.py`, `is/kibana_pano.py`.

**Ne yükledik.** 2 günlük 200.000 satırlık ilk veri (14 günlük 3 milyon satırlık toplu veri değil; o veriden yalnız yukarıdaki özet tablolar yüklendi) toplu hatla aynı temizlikten geçirildi:
- Kirli 375 ve tekrar 402 satır atıldı.
- `ip_bilgisi.csv` ile birleştirildi.
- **199.223 belge** yüklendi (16,5 sn, 29,7 MB).
- Belge `_id`'si 8 alanın SHA-1'i: yeniden yüklemede çift belge oluşmaz.

Akış sonuçları `akis_log.py --es` ile `akis-5xx` ve `akis-yavas-yol` indekslerine `_id = deney|pencere` ile yazılıyor.

**Eşleme kararları** (`dynamic: strict`, tam tablo Ek A.7.2):
- **Tam eşleşme ve terms toplaması için `keyword`:** yol, yol kalıbı, yöntem, durum sınıfı, kurum türü. `text` olsaydı `/urun/123` parçalanır, toplanamazdı.
- **Diğer türler:**
  - `olay_zamani` `date`, `durum` `short`.
  - `ajan` `text` + `ajan.ham` `keyword`: hem sözcükle arama hem dağılım.
- **KVKK:** ham IP ES'ye girmiyor, yalnız son okteti sıfırlanmış `ip_maskeli`.
- **Analizör:** log şablonunda doğal dil yok, Türkçe analizör gerekmedi.
- **`dynamic: strict` neden:** kirli kayıtta tür değişirse eşleme sessizce bozulmasın.
- **Kit ayarı:** 1 parça, 0 replika. Üretimde 3 düğüm, 1 replika (6.3).

**Tablo 9b.1 — İki sorgu, 100'er çağrı (`request_cache=false`)**

| Sorgu | Ne | p50 | p99 |
|---|---|---|---|
| Arama | Verinin son 1 saatinde `/odeme` yolunda `durum ≥ 500` | 8,46 ms | 115,99 ms |
| Toplama | 5xx'ler yol kalıbına göre (ilk 10) + kurum türü kırılımı | 6,93 ms | 93,26 ms |

- İkisi de kartın **p99 ≤ 200 ms** sınırının altında.
- Ölçüm sırasında makinede bir Spark akış işi çalışıyordu. p99 birkaç yavaş çağrıdan geliyor (ES'nin kendi `took` medyanı 4 ms).
- Toplama sorgusunun sonucu toplu hatla tutarlı: en çok 5xx `/urun/{n}`'de, ardından `/static/logo.png` (716, Tablo 6.4 ile aynı). Her yolda 5xx'lerin yaklaşık yarısı veri merkezi IP'lerinden.

**Toplu sonuçlar da ES'de (toplu hattın sonuç tabloları `analiz/sonuc_*.csv`, `is/es_toplu_yukle.py`).** Dört `toplu-ozet-*` indeksi var, belge sayıları CSV satırlarına eşit (24, 13, 4, 336). "Her günün en yüksek 5xx saati" sorgusu p50 5,6 ms, p99 10,16 ms (100 çağrı). Sorgu 7.2'deki bulguyu servis deposundan okuyor: patlama saati günden güne değişiyor.

**Pano.** `bsm461-pano`, 30 sn'de bir otomatik yenilenen üç görsel:
1. Saatlik istek / durum sınıfı (toplu veri).
2. Yol kalıbına göre 5xx (toplu veri).
3. Akıştan gelen 5 dk'lık 5xx oranı ve eşik (`akis-5xx`). Akış verisi, pencere kapandıktan ~180 sn sonra geliyor.

![Şekil 9b.1](../kanit/kibana-pano.png)

**Şekil 9b.1 — Kibana panosu `bsm461-pano` (son 3 gün).** Üstte saatlik istek sayısı durum sınıfına göre: iki günün gündüz/gece döngüsü ve 5xx'in (mavi) arttığı saatler görünüyor. Altta solda 5xx'lerin yol kalıbına göre dağılımı (`/urun/{n}` açık ara önde), sağda akış paneli.

![Şekil 9b.2](../kanit/kibana-pano-akis.png)

**Şekil 9b.2 — Akış paneli, sonuçları ES'ye de yazan akış koşusu (es1) (eşik 0,20, yatay çizgi).** 5 dk'lık kayan pencerelerin 5xx oranı akış işinden Elasticsearch'e yazıldı. 12:06 UTC penceresi (eksende Türkiye saatiyle 15:06) 0,2456 ile eşiği geçti ve `uyari=true` yazıldı. Bu, üretici başlarken oluşan 281 olaylık bir kenar pencere (bkz. 8.1).

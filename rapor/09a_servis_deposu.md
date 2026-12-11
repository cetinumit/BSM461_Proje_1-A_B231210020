# 9. Servis deposu ve arama/pano (Z6, Z9)

## 9.1. Servis deposu (Z6)

Elasticsearch, zaman/yol/durum filtreleri, tarih histogramı, sayısal toplama ve Kibana entegrasyonu nedeniyle seçildi. MongoDB sabit kimlikli erişim ve sık kısmi güncellemede alternatif olabilirdi; karşılaştırmalı hız deneyi yapılmadı. Elasticsearch'te özet sayaçlar aynı belgeye gömülür, kaynak veri kümesi/deney bilgisi izlenebilirlik sağlar. Akışta `akis-5xx` ve `akis-yavas-yol` indekslerinin kimliği deney+pencere başlangıcıdır; yeniden işleme aynı somut indekste aynı belgeyi yeniler. Varsayılan hash routing ile monoton `_id` tek başına sıcak shard oluşturmaz; özel IP/tarih routing veya tek etkin indeks yük yoğunlaştırabilir. MongoDB'de monoton zaman alanı range shard anahtarı olursa yeni yazımlar son aralığa yığılabilir. Laboratuvar ES 1 primary/0 replica; üretim replika ve shard sayısı ölçümle seçilir.

**Tablo 9.1.** Servis sorguları ve ölçüm durumu.

Sıklıklar oturum ve kullanıcı eylemi başına tasarım değerleridir. Toplam üretim sorgu trafiği ölçülmedi. Hedef, senaryo kartındaki istemci p99 sınırıdır.

| Sorgu ve amaç | Hedef indeks | Önerilen sıklık ve dayanak | Hedef p99 | İstemci p50 / p99 | Kanıt ve durum |
|---|---|---|---:|---|---|
| Saatlik trafik · hacim eğrisi | `toplu-ozet-saatlik` | Oturum açılışında veya kapsam değişiminde 1 sorgu; özet sadece toplu yüklemede değişir. | ≤200 ms | — / — | Ayrı sorgu ölçülmedi. |
| En çok 5xx üreten yollar · sıralama | `toplu-ozet-5xx-yol`; mevcut ham varyant `web-loglari` | Oturum açılışında veya filtre değişiminde 1 sorgu; sıralama toplu veri kesitine bağlı. | ≤200 ms | Özet: — / —. Ham yol ve kurum toplaması: 6,93 / 93,26 ms. | Ham varyant hedefi sağladı (`z9_es_toplama_istemci_p50`, `z9_es_toplama_istemci_p99`); özet sorgusu ölçülmedi. |
| Son 5xx penceresi · uyarı durumu | `akis-5xx` | Aktif pano başına 2 sorgu/dk; mevcut 30 sn yenileme aralığı örnek alındı. | ≤200 ms | — / — | Ayrı sorgu ölçülmedi. |
| Son en yavaş yol · pencerenin kazananı | `akis-yavas-yol` | Görünüm açılışında ve pencere değişiminde 1 sorgu; mevcut veri görünümünde sürekli yenilenen ayrı panel yok. | ≤200 ms | — / — | Ayrı sorgu ölçülmedi. |

Dört erişim deseninin ayrı ölçümü için salt okunur Python betiği [servis_sorgu_olc.py](../analiz/k3/servis_sorgu_olc.py) hazırlandı. Betik kurulu indeksleri sorgular, ısınmayı ayırır ve p50/p95/p99 ile hata sayısını JSON satırları olarak verir. Boş sorgu kapsamını başarı olarak saymaz. Yerel Elasticsearch erişilebilir olmadığı için yeni sonuç kaydedilmedi.

Eski 200 binlik ham veri deneyinde ES 199.223 belge içerir; arama p99 115,99 ms ve toplama p99 93,26 ms (100 çağrı, 5 ısınma hariç) ile hedef karşılandı. G17 ile 3 milyonluk Spark deneyinin dört sonuç CSV’si ES’ye yüklendi (24/13/4/336 belge; `z9_toplu_*`). Geçmiş olay yükleyicisi ayrı olarak ham veriyi temizleyip IP’yi maskeler. Spark akış özetleri `--es` ile yazılır; ES1 5xx pencere sayısı ES/S3 4/4'tür, içerik eşitliği kanıtı değildir. Z6 sonuç yazımı akışta mevcuttur. G17 günün en yüksek 5xx oranlı saati sorgusu p50 5,6 ms, p99 10,16 ms (100 çağrı, 5 ısınma hariç), 200 ms hedefi içinde. 14 UTC gün, 15 yerel gün kovasına yayılır. Özetlerde `sum(istek)` kullanılmalı; zaman filtreli yol için gün-yol kırılımı gerekir. Yükleyici strict mapping ve deterministik anahtar kullanır, indeksleri silip yeniden kurar; atomik yayın değildir. 3 milyon ham olayın ES testi ve kalan sorgular ölçülmedi.

Kaynak: `kanit/olcumler.csv` (`z9_es_*`, `z9_s3_akis_5xx_satir`), `kanit/es-sorgular.md`, `is/es_mapping.json`, `is/es_yukle.py`, `is/es_toplu_yukle.py`, `is/akis_log.py`, `is/toplu_is.py`; ayrıntı `analiz/k3/z6_servis_deposu.md`.


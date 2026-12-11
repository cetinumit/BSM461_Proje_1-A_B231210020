# 9. Servis deposu ve arama/pano (Z6, Z9)

## 9.1. Servis deposu (Z6)

Elasticsearch, zaman/yol/durum filtreleri, tarih histogramı, sayısal toplama ve Kibana entegrasyonu nedeniyle seçildi. MongoDB sabit kimlikli erişim ve sık kısmi güncellemede alternatif olabilirdi; karşılaştırmalı hız deneyi yapılmadı. Elasticsearch'te özet sayaçlar aynı belgeye gömülür, kaynak veri kümesi/deney bilgisi izlenebilirlik sağlar. Akışta `akis-5xx` ve `akis-yavas-yol` indekslerinin kimliği deney+pencere başlangıcıdır; yeniden işleme aynı somut indekste aynı belgeyi yeniler. Varsayılan hash routing ile monoton `_id` tek başına sıcak shard oluşturmaz; özel IP/tarih routing veya tek etkin indeks yük yoğunlaştırabilir. MongoDB'de monoton zaman alanı range shard anahtarı olursa yeni yazımlar son aralığa yığılabilir. Laboratuvar ES 1 primary/0 replica; üretim replika ve shard sayısı ölçümle seçilir.

**Tablo 9.1.** Erişim desenleri (sıklık tasarım önerisi, p99 hedefi senaryo gereksinimi).

| Sorgu | Sıklık | Hedef p99 | Ölçüm |
|---|---|---:|---|
| Saatlik trafik | Pano açılışı/tarih filtresi | ≤200 ms | Ayrı test yok |
| 5xx yol sıralaması | Pano açılışı/filtre | ≤200 ms | Yol+kurum toplaması 93,26 ms; tüm olay indeksi, aynı sorgu değil |
| Kapanan 5xx penceresi | Aktif pano 30 sn yenileme | ≤200 ms | Ayrı test yok |
| En yavaş yol | Pano açılışı/pencere değişimi | ≤200 ms | Ayrı test yok |

Eski 200 binlik ham veri deneyinde ES 199.223 belge içerir; arama p99 115,99 ms ve toplama p99 93,26 ms (100 çağrı, 5 ısınma hariç) ile hedef karşılandı. 3 milyonluk yeni Spark sonuçları ES'ye doğrudan yüklenmedi; geçmiş olay yükleyicisi ham veriyi temizleyip IP'yi maskeler. Spark akış özetleri `--es` ile yazılır; ES1 5xx pencere sayısı ES/S3 4/4'tür, içerik eşitliği kanıtı değildir. Z6 sonuç yazımı akışta mevcuttur. Yeni toplu CSV/Delta özetleri (saat/gün, yol, kurum) ayrı mapping ile indekslenebilir; `sum(istek)` kullanılmalı, zaman filtreli yol için gün-yol kırılımı üretilmelidir. 3 milyonluk ES yükü ve kalan sorgular ölçülmemiştir.

Kaynak: `kanit/olcumler.csv` (`z9_es_*`, `z9_s3_akis_5xx_satir`), `kanit/es-sorgular.md`, `is/es_mapping.json`, `is/es_yukle.py`, `is/akis_log.py`, `is/toplu_is.py`; ayrıntı `analiz/k3/z6_servis_deposu.md`.


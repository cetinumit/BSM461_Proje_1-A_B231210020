# 3. Mimari şema ve garanti tablosu (Z0)

Web istekleri üreticiden iki yola ayrılır. **Akış hattı** olayları Kafka üzerinden Spark Structured Streaming'e taşır ve dakikalar içinde sonuç verir. **Toplu hat** ham JSON'u S3'te biriktirir, Spark ile temizleyip özetler. Akış özetleri Elasticsearch'e doğrudan, toplu sonuçlar CSV dosyalarından bir Python yükleyiciyle yazılır; Kibana ikisini de gösterir.

![Şekil 3.1 — Sadeleştirilmiş laboratuvar mimarisi](../analiz/k3/grafikler/mimari_sade.png)

**Şekil 3.1.** Doldurulmuş omurga şeması, ürün ve sürümleriyle. S3 ile akış işlemcisi arasındaki çift yönlü ok checkpoint'i gösterir. Ayrıntılı şema Ek B'dedir.

**Tablo 3.1. Garanti tablosu** (17 bağlantının ayrıntısı Ek B'de)

| Bağlantı | Kaç kopya? Bizde → üretimde | Sıra garantisi var mı? | Ağ bölünürse ne olur? |
|---|---|---|---|
| Kaynak → üretici | Yalnızca bellekte | Üretim sırası | Aynı süreç, ağ yok. Süreç ölürse gönderilmeyen olay kaybolur |
| Üretici → Kafka | 1 → 3 | Yalnızca bölüm içinde (aynı IP) | Onay gelmez, üretici bekleyip yeniden dener |
| Üretici → S3 (ham) | 1 → en az 3 | Dosya içinde | Yazma başarısız olur, üretim yeniden çalıştırılır |
| Kafka → Spark akış | 1 → 3 | Bölüm içinde | Okuma durur, iş checkpoint'ten devam eder |
| Spark akış → S3 | 1 → en az 3 | Pencereye göre | Bitmeyen yığın yeniden işlenir |
| Spark toplu → Delta | 1 → en az 3 | Sürüm sırası | Bitmeyen yazma okuyucuya görünmez |
| Spark → Elasticsearch | 1 → 2 | Yok, belge kimliğiyle yazılır | Yazma hata verir, pano eski kalır |
| Elasticsearch → Kibana | 1 → 2 | Yok | Pano veri gösteremez ya da eski kalır |

**Kitin sadeleştirmeleri.** Her şey tek bilgisayarda çalışıyor: tek Kafka düğümü, tek S3 düğümü, Elasticsearch'te kopya yok, şifre ve TLS kapalı. Üretimde üç Kafka düğümü (`min.insync.replicas=2`), çoğaltmalı nesne deposu, Elasticsearch kopyası, TLS ve erişim kontrolü gerekir. Kafka'dan gelen ham olayları 365 gün saklayan bir arşiv de kurulmalıdır.

**Tutarlılık kararı.** Üretimde Kafka yazma yolunda PC/EC hedefliyoruz: ağ bölünürse yeterli kopyaya yazılamayan olay kabul edilmez, bölünme yokken de dayanıklılık için biraz gecikme ödenir (6. bölüm). Panoda birkaç saniyelik eski veriye izin veriyoruz, yani Elasticsearch tarafı PA/EL'ye yakın. Tek kopyalı laboratuvarda bunları ölçmedik. Bütün hat için uçtan uca "tam bir kez" iddiamız da yok (8. bölüm).

**Tablo B.1.** Ok bazında kopya, sıra ve ağ bölünmesi davranışı. Kopya dayanıklı bağımsız replika anlamındadır; aşağıda belirtilen tüm S3 çıktıları aynı yerel servis/volume üzerindedir.

| Ok | Kopya | Sıra | Ağ bölünmesi / kesinti |
|---|---|---|---|
| 01 Kaynak → üretici | RAM | Üretim sırası | Yerel; süreç durursa tampon kaybı olabilir. |
| 02 Üretici → Kafka | RF1 | Bölüm içi | acks=all; tek broker yoksa bekleme/hata. |
| 03 Üretici → ham S3 | 1 | Dosya içi | PUT ve tüm küme yayını kesilebilir. |
| 04 S3 → Batch | 1 | Global yok | Okuma durur; sabit girdiden yeniden çalıştır. |
| 05 Batch → Parquet | 1 | Global yok | Overwrite yarıda kalabilir. |
| 06 Parquet → Batch | 1 | Global yok | Eksik girdi veya okuma hatası. |
| 07 Batch → Delta | 1 | Commit sürümü | Commit edilmemiş dosya tabloya görünmez; toplu S3 kesinti deneyinde eski sürüm korundu. |
| 08 Batch → CSV/grafik | 1 yerel | Sorgu sırası | Yerel kesintide kısmi çıktı; yeniden üret. |
| 09 Kafka → Streaming | RF1 | Bölüm/ofset | Okuma kesilebilir; checkpoint ile devam. |
| 10 Streaming → Parquet | 1 | Yığın/pencere | Metadata commit veya batch_id overwrite; koşullu güvence. |
| 11 Streaming → checkpoint | 1 | Yığın ilerlemesi | Yazım kesilirse ilerleme durabilir. |
| 12 checkpoint → Streaming | 1 | Ofset/state | Erişim yoksa güvenli devam doğrulanamaz. |
| 13 S3 → Python yükleyici | 1 | Global yok | Okuma kesilir; yeniden yüklemeden önce kontrol. |
| 14 Yükleyici → ES | 1 primary | Global yok | Bulk kısmi hata; deterministik kimlik. |
| 15 Streaming → ES | 1 primary | Pencere kimliği | Bulk hata; S3 ile ortak commit yok. |
| 16 ES → Kibana | 1 kaynak | Global yok | Sorgu hata verir veya eski görünüm kalır. |
| 17 CSV → ES (Python yükleyici) | 1 primary | Anahtar sütunları, global sıra yok | İndeks silinip yeniden kurulur; kesintide kısmi yayın riski. Sürümlü indeks/alias önerilir. |

Kaynak: `docker-compose.yml`, `spark-defaults.conf`, `araclar/uretici.py`, `is/toplu_is.py`, `is/akis_log.py`, `is/es_yukle.py`, `is/es_mapping.json`, `is/es_toplu_yukle.py`, `kanit/kirilma-deneyi-s3.log`, `kanit/kafka-konu.txt`; ayrıntılı ok bazlı açıklama: `analiz/k3/z0_mimari_ve_garantiler.md`.

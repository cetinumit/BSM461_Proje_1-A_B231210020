# 3. Mimari şema ve garanti tablosu (Z0)

Sentetik üretici Python 3.12 ile iki kipte çalışır: tarih bölümlü JSONL ve IP boyutu S3'e yazılır; gerçek zamanlı örnekler Kafka'ya gönderilir. Spark 3.5.3 toplu hatta temizleme, tekilleştirme, JOIN ve özetleme; akışta olay zamanı pencereleri, watermark ve tekilleştirme yapar. SeaweedFS 4.48, Parquet, Delta Lake 3.2.1 ve checkpoint verilerini taşır. Elasticsearch 8.15.3, Python geçmiş olay yükleyicisi ve Spark akış özetlerini indeksler; Kibana 8.15.3 bunları görüntüler. Kafka 4.0.0 konusu 6 bölüm ve tek replika ile ölçülmüştür. Ayrıntılı şemada 17 numaralı ok, Spark sonuç CSV’lerinin Python ile Elasticsearch’e yüklenmesidir.

![Şekil 3.1 — Sadeleştirilmiş laboratuvar mimarisi](../analiz/k3/grafikler/mimari_sade.png)

**Şekil 3.1.** Toplu sonuçlar Spark çıktısı CSV’lerden Python yükleyiciyle Elasticsearch’e aktarılır. S3 ile akış işlemcisi arasındaki dönüş oku checkpoint okumayı gösterir. [Ayrıntılı şema](../analiz/k3/grafikler/mimari.png)

**Tablo 3.1.** Ok bazında kopya, sıra ve ağ bölünmesi davranışı. Kopya dayanıklı bağımsız replika anlamındadır; aşağıda belirtilen tüm S3 çıktıları aynı yerel servis/volume üzerindedir.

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

Kit tek fiziksel bilgisayarda, Kafka RF1 ve ES 1 primary/0 replica ile çalışır. Kafka PLAINTEXT, S3A TLS kapalı, Elasticsearch güvenliği kapalıdır; bunlar üretim ayarları değildir. Üretimde broker çoğaltması (ör. RF3/min ISR2), dayanıklı nesne deposu ve checkpoint, ayrı işlem kaynakları, ES replika, TLS ve erişim kontrolü gerekir. Uçtan uca exactly-once iddiası yoktur. Sürekli 365 günlük Kafka ham arşivi, tepe yük ve ES–Parquet yeniden oynatma uzlaştırması ayrıca doğrulanmalıdır.

**Tutarlılık kararı (Z3 ile ortak):** Üretim Kafka yazma yolunda PC/EC hedeflenir. Ağ bölünmesinde yeterli ISR yoksa yazma reddedilir (C, A’dan ödün); bölünme yokken `acks=all`, RF3 ve min ISR2 ile onay dayanıklılığı için ek gecikme kabul edilir (EC). Bu, Ümit’in `rapor/06_bolumleme.md` §6.4 kararına karşılık gelir; RF1 laboratuvarında çok kopyalı garanti ölçülmemiştir. Elasticsearch pano/arama yolu, refresh nedeniyle eski veri gösterebilir ve Z3’te PA/EL’ye yakın olarak değerlendirilmiştir; bu bir ölçülmüş CAP sınıfı değildir. Delta commit görünürlüğü ayrı kapsamdadır. PC/EC tüm hattın tek bir global garantisi veya uçtan uca exactly-once anlamına gelmez.

Kaynak: `docker-compose.yml`, `spark-defaults.conf`, `araclar/uretici.py`, `is/toplu_is.py`, `is/akis_log.py`, `is/es_yukle.py`, `is/es_mapping.json`, `is/es_toplu_yukle.py`, `kanit/kirilma-deneyi-s3.log`, `kanit/kafka-konu.txt`; ayrıntılı ok bazlı açıklama: `analiz/k3/z0_mimari_ve_garantiler.md`.

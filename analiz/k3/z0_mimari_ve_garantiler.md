# Z0 — Mimari şema ve garanti tablosu

BSM461 · B231210020 · Şablon 1 · Güncel kaynak: main 2724533, K3 çalışma kopyası 5062fd6.

## Mimari

Ödev yönergesi s. 17–18: her kutuda ürün/sürüm, her okta kopya/sıra/ağ bölünmesi. Şema, kodda mevcut veri yollarını gösterir; 17 numaralı ok G17 ile uygulanmış CSV üzerinden toplu özet yüklemesidir; Delta’dan doğrudan okuma değildir. Toplu ve akış üreticileri aynı Python betiğinin farklı kipleridir; Kafka'dan ham S3'e sürekli arşivleme yoktur. Şema tek fiziksel makinedeki Compose servislerini mantıksal olarak ayırır. Parquet dosya biçimidir; ayrı servis değildir. Python grafiklerinde kullanılan Matplotlib sürümü 3.10.8 (bu paketin oluşturulduğu ortam); yerel sürüm sabitlenmediyse doğrulanmalıdır. MongoDB 7.0 kitte alternatif profildir, aktif veri yolunda değildir.

![Mimari şema](grafikler/mimari.png)

```mermaid
flowchart LR
  S["Kaynak<br/>Sentetik e-ticaret logları"]
  U["Toplama / üretici<br/>Python 3.12 · confluent-kafka 2.6.1"]
  K["Kuyruk<br/>Kafka 4.0.0 · 6 bölüm · RF=1"]
  R["Ham JSONL + IP boyutu<br/>SeaweedFS 4.48 / S3"]
  B["Toplu işleme<br/>Spark 3.5.3"]
  P["Temiz + karantina Parquet<br/>Zstd · tarih bölümlü temiz veri"]
  T["Delta özetleri<br/>Delta Lake 3.2.1 / S3"]
  C["Dört CSV + iki grafik<br/>Python / Matplotlib"]
  A["Akış işleme<br/>Spark Structured Streaming 3.5.3"]
  W["Akış Parquet<br/>5xx · yavaş yol · karantina"]
  Q["Checkpoint<br/>S3 / SeaweedFS 4.48"]
  L["Geçmiş olay yükleyici<br/>Python 3.12"]
  E["Servis / arama<br/>Elasticsearch 8.15.3"]
  D["Pano<br/>Kibana 8.15.3"]
  S -->|01| U
  U -->|02| K
  U -->|03| R
  R -->|04| B
  B -->|05| P
  P -->|06| B
  B -->|07| T
  B -->|08| C
  K -->|09| A
  A -->|10| W
  A -->|11| Q
  Q -->|12| A
  R -->|13| L
  L -->|14| E
  A -->|15| E
  E -->|16| D
  C -->|17| E
```

## Ok bazında garanti tablosu

Kopya sayısı bağımsız dayanıklı replika sayısını ifade eder; RAM tamponu, ayrı türetilmiş özet ve Delta tarihçesi yedek replika değildir. Laboratuvarda ağ bölünmesi çoğunlukla tek servis erişim kaybı olarak gözlenir; dağıtık ağ bölünmesi deneyi yapılmadı. Aşağıdaki davranışlar kod ve ayara dayalıdır; deneyle doğrulanan ayrıntılar Z11'dedir.

| Ok | Veri | Kopya | Sıra | Ağ bölünmesi / teslim ve tutarlılık |
|---|---|---|---|---|
| 01 Kaynak → Python üretici | Sentetik olay | Bellek, dayanıklı kopya yok | Üretim sırası; olay zamanı geç gelebilir | Yerel fonksiyon çağrısı; ağ yok. Süreç durursa henüz gönderilmemiş RAM verisi kaybolabilir. |
| 02 Üretici → Kafka | JSON + IP anahtarı | RF=1 | Bölüm içinde kayıt sırası; global sıra yok | acks=all ve idempotent varsayılan; tek broker kesintisinde gönderim bekleyebilir/başarısız olabilir; bilerek tekrarlar kalır. G12'de toparlanma gözlendi; kalıcı teslim genellenmez. |
| 03 Üretici → S3 ham | Tarih bazlı JSONL ve IP boyut CSV | Tek servis/volume | Dosya içi yazım sırası; nesneler arası garanti yok | PUT başarısız olabilir; eski nesneler yeni toplu üretim öncesi silinebildiğinden tüm veri kümesi atomik değil. |
| 04 S3 ham → Spark Batch | JSON ve boyut CSV | Kaynak tek kopya | Paralel okuma, global sıra yok | Erişim yoksa okuma/iş başarısız olabilir; kaynak değişmezse yeniden çalıştırılır. |
| 05 Batch → Parquet | Temiz veri, ayrı karantina | Tek S3 volume | Tarih bölümü, satır sırası garanti değil | Overwrite atomik veri kümesi yayını değildir; kesinti deneyinde okuma hatası/kısmi sonuç görüldü. |
| 06 Parquet → Batch | Temiz veri ve toplama girdisi | Kaynak tek kopya | Global sıra yok | Okuma durur/hata; eksik overwrite girdisi yanlış sonuç üretebilir. Tamamlanmış veri kullanılmalı. |
| 07 Batch → Delta | Dört özet tablo; ayrı Delta deneyinde olay tablosu | Tek S3 volume | Sürüm commit sırası; satır sırası yok | Commit edilmeyen yeni dosyalar okuyucuya görünmez; Z7 tek yazıcı deneyinde eski sürüm korundu. S3 kesintisi altında toplu Delta overwrite testi de önceki sürümün okunabilirliğini gösterdi; çok yazıcı ve akış checkpoint kesintisi test edilmedi. |
| 08 Batch → yerel CSV/grafik | Dört küçültülmüş özet, iki grafik | Tek çalışma klasörü | CSV sorgu sıralaması; grafik belirli sıralama | Ağ aktarımı yok; kesintide yarım CSV olabilir, yeniden üretim ve toplam kontrolü gerekir. |
| 09 Kafka → Spark Streaming | Bölüm/ofset + JSON | Kafka RF=1; state ayrı | Bölüm/ofset sırası; global olay zamanı sırası yok | Ofset okuma durabilir, G12'de iş zaman aşımıyla durdu. Aynı checkpoint ile elle yeniden başlatıldı. |
| 10 Streaming → S3 Parquet | 5xx, tüm/yavaş yollar, kirli | Tek S3 volume | Pencere/batch kimliği; global sıra yok | 5xx/kirli dosya sink metadata günlüğü; yavaş yol batch_id overwrite. r1/r2'de yazılmış pencerelerde fark 0; fiziksel overwrite kesintisine genellenmez. |
| 11 Streaming → checkpoint | Ofset, commit, state | Tek S3 volume | Sorgu/mikro-yığın ilerleme sırası | Yazım başarısızlığı iş ilerlemesini kesebilir. Dayanıklı checkpoint gerekir. |
| 12 checkpoint → Streaming | Yeniden başlatma durumu | Kaynak tek kopya | Sorgu bazlı önceki commit/ofset | Erişilemiyorsa güvenli devam doğrulanamaz; aynı checkpoint ve kaynak korunmalı. |
| 13 S3 ham → Python yükleyici | JSON ve IP boyut CSV | Kaynak tek kopya | Global sıra yok | Okuma kesilirse yükleme tamamlanmaz; yeniden deneme öncesi veri kapsamı ve indeks durumu kontrol edilir. |
| 14 Yükleyici → ES | Maskeli olay belgesi | 1 primary, 0 replica | Belge kimliği, global sıra yok | Bulk kısmen başarısız olabilir. Deterministik SHA-1 kimliği aynı indekste tekrar yazımı sınırlar; yükleyici indeksleri yeniden kurar. |
| 15 Streaming → ES | 5xx / yavaş yol pencereleri (--es) | 1 primary, 0 replica | Deney+pencere kimliği, global sıra yok | Bulk hatası sorguyu durdurabilir. Aynı somut indekste aynı kimlik overwrite; Parquet ile atomik ortak commit yok. ES1 4/4 pencere sayısı, tam uzlaşma değil. |
| 16 ES → Kibana | Arama, toplama, pano | ES tek kopya; pano ayrı veri kopyası değil | Sorgu sırası/filtre, global sıra yok | ES erişilemezse sorgu hata verir/eski görüntü kalabilir. Refresh görünürlüğü sorgu p99'dan farklıdır. |
| 17 CSV → Python toplu yükleyici → ES | Dört toplu CSV özeti | 1 primary, 0 replica | Anahtar sütunlarından deterministik kimlik, global sıra yok | G17: 24/13/4/336 belge; yeniden yükleme indeksleri silip kurar, atomik yayın değildir. Kesintide eksik indeks riski; sürümlü indeks/alias ve doğrulama önerilir. |

## Laboratuvar ve üretim kararı

| Katman | Laboratuvar | Üretim önerisi (uygulanmadı) |
|---|---|---|
| Kafka | Tek broker/controller, 6 bölüm (konu kanıtı; Compose varsayılanı 3), RF1, PLAINTEXT | Örn. 3 broker, RF3, min ISR2 ve acks=all; ayrı hata alanları, TLS/SASL/ACL; lag ve teslim hatası alarmı. Quorum/ISR sağlanmazsa yazımı reddetme pahasına dayanıklılık. |
| Spark | Tek makine, 8 varsayılan shuffle bölümü; toplu iş ve akış kaynak paylaşır | İşlem kaynaklarını ayır; executor ve state kapasitesini tepe yükle ölç; aynı dayanıklı checkpoint ile otomatik restart. |
| S3/Delta | SeaweedFS tek servis/volume; S3A TLS kapalı; Delta commit ve Parquet farklı davranış | Ayrı hata alanlarında dayanıklı nesne deposu, yedek/geri yükleme ve şifreleme; 365 gün ham arşiv işini tamamla; Delta commit okuyucuları, sürüm ve erişim politikası. |
| ES/Kibana | Tek düğüm; 1 primary/0 replica; ES güvenlik kapalı | Çok düğüm, primary ve replica farklı hata alanlarında; TLS/kimlik doğrulama ve yetki; p99, refresh, bulk hatası ve içerik uzlaştırması. |
| Yerel dosyalar | Bind mount üzerinde CSV ve kanıt | Sürümlü, bütünlük doğrulamalı artefakt saklama; kişisel veri minimizasyonu. |

## Kanıt ve sınırlamalar

- `docker-compose.yml`, `spark-defaults.conf`, `araclar/Dockerfile`, `araclar/uretici.py`, `is/toplu_is.py`, `is/akis_log.py`, `is/es_yukle.py`, `is/es_mapping.json`, `is/es_toplu_yukle.py`, `is/kibana_pano.py` gerçek veri yolları ve sürümleri gösterir.
- `kanit/kafka-konu.txt`, `kanit/atomik-yazma-deneyi.txt`, `kanit/yeniden-baslatma-deneyi.md`, `kanit/kirilma-deneyi-kafka.md`, `kanit/olcumler.csv` deney kaynaklarıdır. G12'de pencere yazımı 690 sn (600 sn bütçesinin üstünde); r1/r2 yazılmış pencerelerde fark 0. ES p99 iki sorguda 115,99/93,26 ms (200 binlik ham veri deneyinde). Z7'de Delta eski sağlam sürümü okurken Parquet overwrite bozulabilir.
- **Tutarlılık kararı (Z3 ile ortak):** Üretim Kafka yazma yolunda PC/EC hedeflenir. Ağ bölünmesinde yeterli ISR yoksa yazma reddedilir (C, A’dan ödün); bölünme yokken `acks=all`, RF3 ve min ISR2 ile onay dayanıklılığı için ek gecikme kabul edilir (EC). Bu, Ümit’in `rapor/06_bolumleme.md` §6.4 kararına karşılık gelir; RF1 laboratuvarında çok kopyalı garanti ölçülmemiştir. Elasticsearch pano/arama yolu, refresh nedeniyle eski veri gösterebilir ve Z3’te PA/EL’ye yakın olarak değerlendirilmiştir; bu bir ölçülmüş CAP sınıfı değildir. Delta commit görünürlüğü ayrı kapsamdadır. PC/EC tüm hattın tek bir global garantisi veya uçtan uca exactly-once anlamına gelmez. Üretim ağ bölünmesi ve tepe yük deneyi yoktur.
- Şema mevcut kod ve kayıtlı kanıta dayanır, Docker tekrar çalıştırılmadı. En yavaş yol için ayrı pano paneli, sürekli ham arşiv ve uçtan uca uyarı görünürlüğü açık işlerdir. Z6 ve Z11 ayrıntılarını ayrıca inceleyin.

# 4. Ölçek ve eşik kararı (Z1)

Senaryo kartında ortalama 300 istek/s, tepe çarpanı 4, ham saklama 365 gün, akış cevabı en geç 600 sn ve servis sorgusu p99 en fazla 200 ms'dir. 200 binlik ham profilde olay başına 179 bayt ölçülmüştür (`toplu_ort_olay_boyutu`). Bir istek bir olay varsayımıyla günlük olay sayısı = 300 × 86.400 = 25,92 milyon; günlük hacim = olay sayısı × 179 / 10⁹ = 4,64 GB. 365 günlük hacim 1,69 TB'dir (ondalık birimler, tek ham kopya; indeks, replika ve protokol ek yükü hariç).

**Tablo 4.1.** Ölçek tahminleri (matematiksel hesap).

| Ölçek | Ortalama / tepe (olay/s) | Günlük olay | Günlük ham (GB) | 365 gün ham (TB) |
|---|---:|---:|---:|---:|
| 1× | 300 / 1.200 | 25,92 milyon | 4,64 | 1,69 |
| 10× | 3.000 / 12.000 | 259,2 milyon | 46,40 | 16,93 |
| 100× | 30.000 / 120.000 | 2,592 milyar | 463,97 | 169,35 |

**Karar:** H01 ders notu s. 11, Bölüm 7 tablosuna göre günlük 4,64 GB tek makineyle işlenebilir hacimdedir. Yıllık 1,69 TB güçlü sunucuda da tutulabilir; dayanıklılık ve sürekli büyüme için işlemden bağımsız dağıtık nesne deposu seçilir. 10× ölçekte günlük disk tabanlı tarama mümkün, arşiv için dağıtık depo gereklidir; 100× ölçekte sürekli akış ve arşiv dağıtık işlem/depolama gerektirir. Saklama ortalama hıza, işlem kapasitesi tepe 1.200 olay/s ve toparlanma yüküne göre planlanır.

3 milyon ham satırdaki biçim deneyinde JSON 540 MB, Zstd Parquet 39 MB (ölçülen boyut oranı 13,86 kat; `z2_json_parquet_zstd_oran`). Oran sabit varsayılırsa analitik kopya 0,335 GB/gün ve 0,122 TB/yıl olur; ham saklamanın yerine geçmez. Kafka tek bölüm tüketim medyanı 52.843,4 mesaj/s (`z8_kapasite_tuketici`) yalnız bileşen ölçümüdür; ilk tıkanması beklenen bileşen Spark Structured Streaming’dir: pencere/tekilleştirme state’i, shuffle ve checkpoint yazımı tek makinede kaynak paylaşır. S3 I/O bu baskıyı artırabilir. Deneyimiz bunu doğruladı: senaryo tepesine çok yakın yükü (1.180 olay/s) kaldıran hatta, tepenin yaklaşık 9 katında (10.854 olay/s) ilk çöken parça belleği dolan Spark oldu (11. bölüm, Deney 6). G12 Kafka kesintisinde pencere başlangıcından Spark yazımına 690 sn ölçülmüş ve 600 sn bütçesi aşılmıştır (`z8_g12_gecikme_baslangic_max`); uçtan uca uyarı teslimi ölçülmemiştir. 365 günlük arşiv doğrulanmadı.

Hacim ve ölçek türetimleri ölçüm değil matematiksel hesaptır; `kanit/hesaplar.csv` içinde ayrı tutulur.

Kaynaklar: `kanit/senaryo.txt`, `kanit/olcumler.csv`, `kanit/hesaplar.csv`, BSM 461 Büyük Veriye Giriş, Hafta 1 Ders Notu (H01-ders-notu.pdf), s. 11/32, Bölüm 7, “Tek Makine 2026’da Nereye Kadar Gider?”; ayrıntı: `analiz/k3/z1_olcek.md`.

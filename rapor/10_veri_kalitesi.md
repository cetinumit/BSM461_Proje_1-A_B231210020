# 10. Veri kalitesi ve bulgular (Z10)

Ham loglarda bilinçli dört kusur vardır: IP çarpıklığı, geç gelen olay, tekrar ve eksik/null alan. Önceki 200 binlik profil çarpıklık/tekrar analizi içindir; aşağıdaki 3 milyonluk 14 UTC günlük nihai toplu koşudan farklıdır. Toplu hat sekiz alanda null kontrolü yapar; kusurlu alan listesiyle karantinaya yazar ve geçerli kayıtları sekiz alanda tekilleştirir. Boş metin, tarih biçimi ve değer aralığı için eksiksiz doğrulama uygulanmış değildir. Akışta 2 dk watermark ve geçerli kayıt tekilleştirmesi kullanılır.

**Tablo 10.1.** Nihai toplu kalite sayımları (`kanit/olcumler.csv`, `z10_*`).

| Kategori | Satır |
|---|---:|
| Ham | 3.000.000 |
| Eksik alan | 3.036 |
| Açık null | 2.991 |
| Toplam karantina | 6.027 |
| Geçerli tekrar fazlası | 5.922 |
| Temiz ve tekil | 2.988.051 |

Normal G10 akışında 36.065 mesaj, 78 kirli çıktı ve 65 elenen geçerli tekrar kaydedildi (`z8_g10_*`). Uzun gecikmeli stres koşusunda yazılmış sabit pencerelerde %29,982 eksik sayım gözlendi; normal kart koşusuna genellenmez. Dört toplu sonuç CSV'sinde istek toplamı 2.988.051 ve hata toplamı 202.923'tür (hesaplar.csv). 5xx filtresi mevcut kodda `durum >= 500` olarak uygulanır.

**KVKK kararı:** S3 ham sentetik IP bölümleme ve JOIN için korunur. Elasticsearch son okteti sıfırlar; Kibana ham IP göstermez, özetlerde IP tutulmaz. Bu rapordaki birkaç tam IP örneği sentetik veridendir, gerçek bir kişiye ait değildir. Maskeleme anonimleştirme garantisi değildir. Delta sürüm 1'de maskeleme uygulanmış olsa da sürüm 0 tam IP'leri korur; gerçek kişisel veride erişim, hukuki saklama ve eski sürümlerin güvenli yönetimi gerekir. 365 gün senaryo gereksinimi hukuki dayanak değildir.

![Şekil 10.1 — Günün saatlerine göre trafik](../analiz/k3/grafikler/saatlik_trafik.png)

**Şekil 10.1.** 22.00 (Türkiye saati), 14 UTC günlük kesitte 239.005 istekle en yoğun saat dilimidir; grafik günlük ortalama değil saat bazında toplamdır.

![Şekil 10.2 — En çok 5xx üreten 10 yol](../analiz/k3/grafikler/5xx_yollar.png)

**Şekil 10.2.** `/urun/{n}` 77.864 hata ile ilk sıradadır; 1.150.114 istek içinde hata oranı %6,77 olup bu sonuç en yüksek hata oranını göstermez.

![Saatlik 5xx hata oranı, UTC](../analiz/k3/grafikler/saatlik_5xx_isi_haritasi.png)

**Şekil 10.3.** Gün ve saat bazında 5xx hata oranı (UTC). CSV’deki Türkiye saati etiketlerini UTC’ye dönüştürünce 27 Kasım–10 Aralık 2026 arasındaki 14 günün her biri 24 saat içeriyor. Her UTC günde %10’u aşan bir saat var. Bu saatlerde 5xx payı %28,719–33,333, diğer saatlerde en fazla %6,952. Sıçrama saati günden güne değişiyor. Pay, ilgili saatteki 5xx sayısının toplam istek sayısına bölünmesiyle hesaplandı. Türkiye saatiyle ilk ve son takvim günü kısmi. Bölüm 7.2 bulguyu yorumluyor. [Gün-saat CSV’si](../analiz/sonuc_gun_saat.csv) · [Ölçüm kayıtları](../kanit/olcumler.csv)

Kaynak: `is/toplu_is.py`, `is/akis_log.py`, `is/es_yukle.py`, `kanit/olcumler.csv`, `kanit/hesaplar.csv`, `kanit/delta-history.txt`, `analiz/sonuc_saatlik.csv`, `analiz/sonuc_5xx_yol.csv`, `analiz/sonuc_gun_saat.csv`, `analiz/k3/grafikleri_uret.py`; ayrıntı `analiz/k3/z10_veri_kalitesi.md`. KVKK kaynakları: ayrıntılı analizde belirtilen Kurum bağlantıları; 6698 sayılı Kanun, md. 3–4.

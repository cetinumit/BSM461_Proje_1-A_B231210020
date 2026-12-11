# 2. Özet

Bir e-ticaret sitesinin web isteklerini iki yoldan işleyen bir log sistemi kurduk. **Akış hattı** (Kafka, Spark Structured Streaming) sorunları dakikalar içinde fark ediyor. **Toplu hat** (S3, Spark, Delta Lake) 14 günlük, 3.000.000 satırlık geçmişi analiz ediyor. Sonuçlar Elasticsearch'te aranabiliyor, Kibana panosunda görülüyor.

**Tablo 2.1. Dört sorumuz ve cevapları**

| | Soru | Cevap |
|---|---|---|
| Akış 1 | Son 5 dakikada 5xx hata oranı eşiği aştı mı? | Eşik %20. Oran aşılınca uyarı, senaryo koşulunda en kötü 480 sn'de çıkıyor (sınır 600 sn). |
| Akış 2 | Ortalama yanıt süresi en yüksek yol hangisi? | `/sepet`. Geçmiş veride de 5 dakikalık pencerelerin %95,1'inde en yavaş yol. |
| Toplu 1 | Trafik günün saatine göre nasıl değişiyor? | En yoğun saat 22.00, en sakin saat 03.00. Aradaki fark yaklaşık 13 kat. |
| Toplu 2 | En çok 5xx hatasını hangi yollar üretiyor? | `/urun/{n}`, ama yalnızca en çok kullanılan yol olduğu için. Hata oranı bütün yollarda birbirine yakın. |

**En önemli üç bulgu**

1. **Hatalar her gün bir saatte patlıyor.** 14 günün her birinde tam bir saat 5xx oranı %28,7 ile %33,3 arasına çıkıyor, kalan 322 saatte %7'yi geçmiyor. Saat her gün değiştiği için sabit saatli kontrol yetmez, sürekli uyarı gerekir (7. bölüm).
2. **Sepet sayfası yavaş.** `/sepet` ortalama 229,5 ms'de yanıt veriyor; yolların ortancası 49,1 ms, yani 4,7 kat fark var. İkinci sırada 137,5 ms ile `/api/arama` geliyor `[z8_yavas_yol_*]`.
3. **Yarıda kalan bir yazma veriyi sessizce eksiltebiliyor.** İşi yazarken öldürdüğümüzde düz Parquet'te verinin yalnızca %12,5'i kaldı ve Spark hata vermedi. Delta Lake'te hiçbir satır kaybolmadı (5. bölüm).
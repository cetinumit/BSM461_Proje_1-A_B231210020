# 12. Yapay zekâ kullanım beyanı: Hüseyin

K3 çalışmaları kapsamında ChatGPT ve VS Code içerisindeki Codex araçlarından yararlanılmıştır. Yapay zekâ ağırlıklı olarak Python betiklerinin ilk hâlinin yazılması, matematiksel hesaplamaların kodlanması, mimari şema ve garanti tablosunun oluşturulması, veri görselleştirme, teknik rapor taslaklarının hazırlanması ve rapor bölümlerinin birleştirilmesi aşamalarında kullanılmıştır.

Z0, Z1, Z6, Z10 ve Z11 kapsamındaki teknik planlama, kaynak kod ve deney kanıtlarının incelenmesi, analiz yöntemlerinin değerlendirilmesi ve sonuçların yorumlanmasında da yapay zekâ desteği alınmıştır. Önerilen çözümlerin gözden geçirilmesi, ekip geri bildirimleri doğrultusunda çalışmaların yönlendirilmesi, GitHub entegrasyonu ve teslim hazırlıkları tarafımdan yürütülmüştür.

Grafikler mevcut Spark sonuç CSV’lerinden Python/Matplotlib ile üretilmiştir. Son rapor hazırlığında Codex, sade mimari şema, hata patlaması ısı haritası, sorgu ölçüm betiği, kurulum kontrol listesi ve rapor üretim araçlarının hazırlanmasına destek olmuştur. Deney sonuçları ekip üyelerinin gerçek ölçüm ve kanıt dosyalarından alınmış, hesaplanan değerler gerçek ölçümlerden ayrı tutulmuştur. Bu kapsamda tarafımdan yeni bir Docker, Spark, Kafka veya Elasticsearch performans deneyi gerçekleştirilmemiştir.

Yapay zekâ yardımıyla ilk hâli hazırlanan dosyalar Ek E’de belirtilmiştir. Kullanılan yöntemlerin, teknik kararların ve teslim edilen çalışmaların sorumluluğu proje ekibine aittir.

**ChatGPT ve Codex'in ilk hâlini hazırladığı dosyalar:**

- Analiz ve hesaplama: `analiz/k3/z0_mimari_ve_garantiler.md`, `analiz/k3/z1_olcek.md`, `analiz/k3/z6_servis_deposu.md`, `analiz/k3/z10_veri_kalitesi.md`, `analiz/k3/z11_kirilma_tablosu.md`, `analiz/k3/grafikleri_uret.py`, `analiz/k3/rapor_gorselleri.py`, `analiz/k3/servis_sorgu_olc.py`, `analiz/k3/grafikler/mimari.dot`, `kanit/hesaplar.csv`
- Rapor ve rapor üretimi: `rapor/03_mimari.md`, `rapor/04_olcek.md`, `rapor/09a_servis_deposu.md`, `rapor/10_veri_kalitesi.md`, `rapor/11_kirilma.md`, `rapor/12_yz_beyani_k3.md`, `rapor/teslim_taslagi.md`, `rapor/temiz_kurulum_kontrol_listesi.md`, `rapor/raporu_birlestir.py`, `rapor/raporu_disa_aktar.py`
- YZ yardımıyla hazırlanan betiklerden üretilen görseller (`analiz/k3/grafikler/`): `5xx_yollar.png`, `mimari.png`, `mimari.svg`, `mimari_sade.png`, `saatlik_trafik.png`, `saatlik_5xx_isi_haritasi.png`

Z11'in (`rapor/11_kirilma.md`) sonraki düzenlemelerine Alpcan da katkı sağlamıştır.

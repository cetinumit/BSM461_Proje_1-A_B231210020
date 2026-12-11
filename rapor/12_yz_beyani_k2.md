# 12. Yapay zekâ kullanım beyanı — Ümit (bölümleme, akış hattı, arama, Kafka kırılma deneyi)

Bu bölümdeki işlerde iki yapay zekâ aracı kullanıldı. **Claude (sohbet)** planlama ve inceleme için kullanıldı: görevleri, kabul ölçütlerini ve rapor yapısını önerdi; Claude Code'un ara raporlarını git geçmişiyle karşılaştırarak doğruladı ve bölümler arasındaki tutarsızlıkları (ör. hata patlaması saatinin iki günlük veriden genellenmesi) düzeltme görevine dönüştürdü. Ekip yol haritasının (Word) gözden geçirilmesinde de kullanıldı. Eşiğin p99 yerine 0,20 seçilmesini Claude Code önerdi, Ümit inceleyip onayladı. **Claude Code** uygulama için kullanıldı: aşağıdaki kodun ve rapor taslaklarının ilk hâlini yazdı, deneyleri Docker ortamında çalıştırdı ve sonuçları `kanit/olcumler.csv`'ye yazdı. Kararları (bölüm sayısı, watermark, eşik, ES eşlemesi, deney tasarımı) Ümit onayladı ya da yönlendirdi; Ümit sunumda bunları savunacak. Rapordaki her sayı, adı `olcumler.csv`'de bulunan gerçek bir komut çıktısından gelir; ölçülmeyen değerler "hesap, ölçülmedi" diye işaretlidir. Commit'lerin yazarı Ümit'in kendi git kimliğidir.

**Claude Code'un yazdığı (ilk hâl) dosyalar:**
- Akış hattı ve ölçüm: `is/akis_log.py`, `is/akis_ozet.py`, `is/esik_hesapla.py`, `is/bolumleme_olcum.py`
- Elasticsearch / Kibana: `is/es_mapping.json`, `is/es_yukle.py`, `is/es_sorgu_olcum.py`, `is/kibana_pano.py`
- Analiz ve deney betikleri: `analiz/kafka_bolum_dagilimi.py`, `analiz/konu_sifirla.py`, `analiz/akis_deneyi.sh`, `analiz/kirilma_kafka.sh`, `analiz/kusur_ornekleri.py`, `analiz/alan_profili.py`, `analiz/olay_boyutu.py`, `analiz/veri_sozlugu.md`
- Rapor taslakları: `rapor/06_bolumleme.md`, `rapor/08_akis.md`, `rapor/09b_arama.md`, `rapor/ek_akis_deneyleri.md`, bu dosya ve `rapor/13_katki_k2.md`; README'deki "Akış hattı ve arama" bölümü
- Deney yazıları: `kanit/kirilma-deneyi-kafka.md`, `kanit/watermark-deneyi.md`, `kanit/yeniden-baslatma-deneyi.md`, `kanit/uyari-gosterimi.md`, `kanit/es-sorgular.md`
- Komut çıktıları (elle yazılmadı): `kanit/*.txt`, `kanit/*.log`, `kanit/akis-ilerleme-*.jsonl`, `kanit/olcumler.csv` satırları
- Kitte tek değişiklik: `docker-compose.yml` S3 sağlık denetimi (`localhost` → `127.0.0.1`)

**YZ'siz:** ekran görüntüleri (`kanit/ortam.png`, `kanit/kibana-pano*.png`) Ümit'in; başlangıç kiti (`araclar/`, kit iskeletleri) dersin.

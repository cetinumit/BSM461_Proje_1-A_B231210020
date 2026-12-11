# 12. Yapay zekâ kullanım beyanı: K1 (Alpcan: depolama, toplu hat, tablo biçimi, S3 kırılma deneyi)

Bu bölümdeki işlerde **Claude (sohbet)** ve **Claude Code** kullanıldı.

**Yapay zekânın yaptıkları:** Claude (sohbet) ilk iş planını çıkardı. Claude Code aşağıdaki kodların ve rapor metinlerinin ilk hâlini yazdı, kodları Docker ortamında önceden denedi, ölçümlerin yorumlanmasına ve bölümlerin kontrolüne yardım etti. Birleşik raporun son düzenlemesini ayrı bir dalda doğrudan yaptı ve sunumun ilk hâlini hazırladı. Teknik kararları (karantina, zstd, günde tek dosya, broadcast JOIN, Delta) gerekçeleriyle önerdi.

**Alpcan'ın yaptıkları:**
- **Kurulum ve veri:** Docker ortamını kendi bilgisayarında kurdu, çıkan hataları Claude Code'un yardımıyla giderdi, 3 milyon satırlık veriyi üretti.
- **Kod:** Claude Code'un dosyaları doğrudan yazması yerine, neyin nerede olduğunu öğrenmek için kodları depoya kendisi ekledi.
- **Deneyler:** Kayda geçen bütün K1 deneylerini kendi bilgisayarında çalıştırdı: toplu iş, biçim ve dosya düzeni ölçümleri, yarıda kesilen yazma, S3 durdurma, tepe yük. Toplu hattı ve biçim ölçümünü önce kaydetmeden denedi, sonuçlar beklenenle tutunca kaydetti.
- **Kanıt:** Spark UI'dan görev sürelerini gösteren ekran görüntülerini aldı.
- **Karar:** Önerilen kararları inceleyip kabul etti.
- **Ekip:** Dal, commit ve main'e birleştirme işlerini yürüttü; bölümler arasındaki tutarsızlıkları ekip arkadaşlarına iletip düzeltilmelerini takip etti.

Rapordaki K1 ölçümleri bu çalıştırmalardan gelir; tepe yük deneyinin son üç değerini Claude Code aynı deneyin verisinden hesapladı. `olcumler.csv`'deki `z5_ui_*`, `z5_s1_*`, `z5_s2_*`, `z5_genel_*`, `z5_patlama_*` ve `z5_normal_*` satırları, ekran görüntülerinden ve `analiz/sonuc_*.csv` dosyalarından Claude Code yardımıyla çıkarıldı.

**Claude Code'un ilk hâlini yazdığı dosyalar:** `is/toplu_is.py`, `is/bicim_olcum.py`, `is/dosya_duzeni.py`, `is/delta_deneyi.py`, `is/pencere_farki.py`, `analiz/kirilma_s3.sh`, `analiz/kirilma_tepe_yuk.sh`, `analiz/yavas_yol.py`, `rapor/02_ozet.md`, `rapor/05_depolama.md`, `rapor/07_toplu_hat.md`, `rapor/11_kirilma.md`, `rapor/03_mimari.md`'nin son hâli, sunum, README'deki "Sıfırdan çalıştırma" bölümü, bu dosya ve `rapor/13_katki_k1.md`.
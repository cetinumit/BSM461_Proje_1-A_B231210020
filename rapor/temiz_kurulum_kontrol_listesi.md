# Temiz kurulum kontrol listesi

Bu liste, teslim commit'inin yeterli kaynağa sahip ayrı bir bilgisayarda temiz kurulumunu sınamak içindir. Mevcut deney verilerini taşıyan Docker ortamı bu test için kullanılmamalıdır. Compose dosyası sabit kapsayıcı adları ve host portları kullanır. Yalnızca proje adı değiştirmek, aynı makinedeki çakışmaları engellemez.

## Başlamadan önce

- [ ] `teslim` etiketinin işaret ettiği kaynak kodu yeni bir klasöre alın. Test edilen commit, işletim sistemi, Docker/Compose sürümü ve ayrılan bellek kaydedilsin.
- [ ] 9092, 8333, 4040, 9200 ve 5601 portlarının boş olduğunu ve mevcut deney kapsayıcılarının bu ortamda bulunmadığını doğrulayın. MongoDB profili ayrıca sınanacaksa 27017'yi kontrol edin.
- [ ] `docker compose config --quiet` ile yapılandırmayı doğrulayın. Bu adım sadece yapılandırmayı sınar.
- [ ] Markdown kaynak, pano ve sorgu adımları için `is/es_toplu_yukle.py`, `is/es_yukle.py`, `is/akis_log.py`, `is/kibana_pano.py` ve dört `analiz/sonuc_*.csv` dosyasını kontrol edin.

## Yalıtılmış ortamda çalışma

1. README Adım 1 ile araç imajını oluşturun, çekirdeği başlatın ve Python ile Spark ortam doğrulamasını tamamlayın.
2. README Adım 2 ile 14 günlük toplu koşuyu çalıştırın. Dört çıktı CSV’sini, karantina/temiz kayıt sayaçlarını, örnek sorgu sonuçlarını ve Spark UI kanıtını kontrol edin.
3. README Adım 3 ile Kafka konusunu yalnız bu test ortamında hazırlayın. İki akış sonucunu ve checkpoint/karantina hedeflerini gözleyin. Akış özeti ile yazılmış pencereleri karşılaştırın.
4. Arama profillerini açın. README Adım 4’teki iki günlük örnek, önceki ham S3 loglarını değiştirebilir. Önce nihai toplu çıktıların oluşturulduğunu doğrulayın. K1’in dört sonuç CSV’sini indekslemek için `docker compose exec araclar python is/es_toplu_yukle.py` çalıştırılır. Ham `web-loglari` yükleyicisi mevcut akış indekslerini de yeniden kurar. Bu nedenle test akışının ES yazımından önce hazırlık yapılmalı ve test için mevcut checkpoint tekrar kullanılmamalıdır.
5. Akışın ES yazımını ayrı, benzersiz `--deney` ile `is/akis_log.py --cikti s3 --es` üzerinden sınayın. `akis-5xx` ve `akis-yavas-yol` belgelerini ve Kibana’da doğru zaman aralığı/deney görünürlüğünü kontrol edin.
6. Hazır indeksler üzerinde, koşu ve pencere aralığına uygun değerlerle `python analiz/k3/servis_sorgu_olc.py --deney es1 --baslangic 2026-12-11T12:00:00Z --bitis 2026-12-11T12:30:00Z --kosul yalitilmis-test` çalıştırılabilir. Örnek parametreler yalnız ES1 verisi gerçekten yüklüyse geçerlidir.
7. Komut, sonuç, tarih, test makinesi ve bulunan sorunu kaydedin. Uygunsa test kapsayıcılarını `docker compose stop` ile durdurun. Deney volume’lerini silmeyin.

## Bu hazırlıkta yapılan kontrol

Compose söz dizimi doğrulaması başarılı oldu. Docker’ın kullanıcı yapılandırma dosyasına erişim uyarısı verdiği kaydedildi. Yerel Elasticsearch 9200 uç noktası yanıt vermedi. Tam kurulum, servis başlatma, veri yazma ve ölçüm bu hazırlıkta yürütülmedi.

## Onaydan sonra teslim dosyalarını üretme

1. Ekip özet, Z11, bekleyen tepe yük kanıtı ve bireysel beyanları kontrol etsin. Rapor taslağındaki onay alanlarını, onay veren üyelerin bilgisiyle doldurun.
2. Ekip kaynak kodun son hâlini commit’e bağlayıp `teslim` etiketini oluşturduktan sonra `git rev-parse teslim` ile tam kimliği alın. `python rapor/raporu_birlestir.py --teslim-commit <KIMLIK>` kaynak metni yeniden birleştirir. Sonradan yapılan onay ve teslim durumuna ilişkin düzeltmeleri Markdown kaynakta kontrol edin.
3. `python rapor/raporu_disa_aktar.py` ile DOCX ve PDF’yi repo dışına çıkarın. PDF’nin ana sayfa sayısı ekler hariç 25’i geçmemeli. Ekip onayları ve kapak kimliği kesinleştiğinde dosyayı yönergedeki rapor adıyla kaydedin.
4. Ayrı sunum PDF’sini ve raporu bir ekip üyesi SABİS’e yüklesin. Açık GitHub deposundaki `teslim` etiketi ile PDF kapağındaki commit aynı olmalı.

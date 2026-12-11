# 7. Toplu hat (Z5)

> Sayıların kaynağı `kanit/olcumler.csv`; köşeli parantez ölçüm adıdır.
> Kod: `is/toplu_is.py`. Veri: grup B231210020'un 14 günlük toplu verisi, 3.000.000 satır `[z10_ham_satir]`.

## 7.1 Ne yaptık, neden böyle yaptık?

**Şekil 7.1. Toplu hattın adımları**

```
S3 ham JSON ──► şemayla oku ──► kusurlu mu? ──evet──► karantina (Parquet)
(3.000.000)                          │ hayır
                                     ▼
                   tekrarları ayıkla (8 alan) ──► temiz Parquet (zstd, tarih=…/)
                                     │ 2.988.051 satır
                                     ▼
                   ip_bilgisi ile JOIN ──► toplulaştırma ──► Delta tablosu + CSV
```

- **Şemayı elle verdik.** Spark'a bıraksaydık sütun tiplerini bulmak için bütün JSON'u bir kez fazladan okurdu.
- **Kusurlu kayıtları silmedik, karantinaya ayırdık.** Silseydik neyin neden dışarıda kaldığını sonradan gösteremezdik. Her kaydın hangi alanının bozuk olduğu da yazılıyor (`s3a://islenmis/log_kirli/`). Sayımlar 10. bölümde.
- **Tekrarları 8 alanın tamamına göre ayıkladık.** Log kaydında olay kimliği yok. Daha az alan kullansak farklı iki isteği aynı sanabilirdik.
- **Yolları kalıba çevirdik.** `/urun/17` ve `/urun/342` ayrı sayılsaydı ürün sayfaları yüzlerce küçük satıra bölünür, sıralamada görünmezdi.

Okuma, temizleme ve yazma 11,5 sn sürdü `[z5_temizle_yaz_suresi]`.

**Neden Spark?** Bu deneydeki 540 MB'lık veri `[z2_json_boyut]` tek makinede DuckDB ya da pandas ile de işlenirdi. Spark'ı, senaryodaki bir yıllık ham veri için (4. bölüm) aynı kodun kümede de çalışabilmesi nedeniyle seçtik.

## 7.2 İki toplu soru ve cevapları

**Soru 1: Trafik günün saatine göre nasıl değişiyor?** En yoğun saat 22.00 (239.005 istek), en sakin saat 03.00 (18.423 istek). Aradaki fark yaklaşık 13 kat `[z5_s1_en_yogun_saat_istek, z5_s1_en_sakin_saat_istek]`. Saatler Türkiye saatidir; kayıtlar UTC olduğu için çevirmeseydik bütün desen 3 saat kayardı. Grafik: Şekil 10.1.

**Soru 2: En çok 5xx hatasını hangi yollar üretiyor?** İlk sırada 77.864 hatayla `/urun/{n}` var `[z5_s2_urun_5xx]`. Ama bu yol bozuk değil, en çok kullanılan yol: isteklerin %38,49'unu, hataların %38,37'sini alıyor. Hata oranı bütün yollarda %6,72 ile %6,86 arasında. Grafik: Şekil 10.2.

**JOIN: Hata oranı kurum türüne göre değişiyor mu?** Hayır.

**Tablo 7.1. Kurum türüne göre 5xx oranı** (`analiz/sonuc_5xx_kurum.csv`)

| Kurum türü | İstek | 5xx | 5xx oranı |
|---|---:|---:|---:|
| mobil | 342.311 | 23.372 | %6,83 |
| veri-merkezi | 1.537.744 | 104.590 | %6,80 |
| ev | 825.809 | 55.965 | %6,78 |
| kurumsal | 282.187 | 18.996 | %6,73 |

**Asıl bulgu: hatalar yolda ya da kaynakta değil, zamanda toplanıyor.** Gün ve saat kırılımında (`analiz/sonuc_gun_saat.csv`) 14 günün her birinde tam bir saat 5xx oranı %28,7 ile %33,3 arasına çıkıyor. Kalan 322 saatin hiçbiri %7'yi geçmiyor `[z5_patlama_*, z5_normal_saat_oran_max]`. Patlama saati günden güne değişiyor. Bu yüzden sabit saatli bir kontrol işe yaramaz, 8. bölümdeki sürekli uyarı gerekir.

## 7.3 Map, shuffle, reduce

JOIN'li sorgu üç aşamada çalışıyor:

1. **Map:** Parquet dosyaları paralel okunur, her görev kendi satırlarını kurum türüne göre ön-sayar.
2. **Shuffle:** Ara sayılar kurum türüne göre aynı yere toplanır.
3. **Reduce:** Aynı türün ara sayıları birleştirilip oran hesaplanır.

Shuffle kaçınılmaz, çünkü aynı kurum türünün satırları farklı dosyalarda duruyor ve doğru toplam için bir araya gelmeleri gerekiyor. Ön-sayım sayesinde 3 milyon satır değil, yalnızca birkaç ara sayı taşınıyor: bu aşamada yazılan shuffle verisi 3,0 KiB `[z5_ui_broadcast_shuffle_write]`.

## 7.4 `explain()` çıktısı ne söylüyor?

Seçtiğimiz planın kısaltılmış hâli aşağıda, tamamı `kanit/explain-1.txt` içinde. Plan aşağıdan yukarı okunur.

```
Sort (13)
+- Exchange (12)                 rangepartitioning(oran_5xx_yuzde DESC, 8)
   +- HashAggregate (11)         son toplam
      +- Exchange (10)           hashpartitioning(kurum_turu, 8)
         +- HashAggregate (9)    ön-sayım (partial_count)
            +- BroadcastHashJoin (7)
               :- Scan parquet (1)        ReadSchema: struct<ip, durum>
               +- BroadcastExchange (6)
                  +- Scan csv (4)         ReadSchema: struct<ip, kurum_turu>
```

**Tablo 7.2. Plandaki her Exchange neden var?**

| Düğüm | Neden var? |
|---|---|
| BroadcastExchange (6) | Küçük IP tablosu bütün görevlere kopyalanır. Bu bir shuffle değildir, büyük log tablosu yerinden oynamaz. |
| Exchange (10) | `groupBy(kurum_turu)`: aynı türün ara sayıları aynı görevde toplanmalı. |
| Exchange (12) | `orderBy`: bütün sonucu sıralamak için değerler aralıklara bölünür. |

**JOIN stratejisi:** BroadcastHashJoin. IP tablosu 42,4 KiB `[z5_ui_ip_tablosu_boyut]`, Spark'ın broadcast sınırı olan 10 MB'ın çok altında.

**Sütun budama (ReadSchema):** Temiz tablodaki 10 sütundan yalnızca 2'si okunuyor. JSON'da her satırın tamamını okumak gerekirdi.

**Aşağı itilen filtre (PushedFilters):** Yalnızca 5xx satırlarını sayan ikinci sorguda planda `GreaterThanOrEqual(durum,500)` görünüyor, yani filtre Parquet okuyucusuna itilmiş. Bizim veride bunun kazancı sınırlı: 5xx kayıtları bütün güne dağıldığı için hiç 5xx içermeyen, atlanabilecek blok az. Asıl kazanç sütun budamadan geliyor.

## 7.5 Spark UI: aşamalar ve görev süreleri

**Şekil 7.2. JOIN ölçümünün aşamaları**

![Spark UI aşama listesi](../kanit/spark-ui-asamalar.png)

Farkı en iyi bu ekran gösteriyor. Aynı okuma aşaması sort-merge ile **20,9 MiB** (aşama 284), broadcast ile **3,0 KiB** (aşama 276) shuffle verisi yazıyor.

**Şekil 7.3. Aşama 284'ün görev süreleri**

![Görev zaman çizelgesi](../kanit/spark-ui-gorev-suresi-1.png)

![Görev özeti](../kanit/spark-ui-gorev-suresi-2.png)

Bu aşamada 10 görev var. Medyan ve en uzun görev 0,2 sn, en kısası 74 ms. Kısa olan görev 105.206 satır, diğerleri yaklaşık 320.000 satır okumuş. Bekleten yavaş bir görev olmadığı için **okuma aşamasında çarpıklık yok**. Bu ekran yalnızca okuma tarafını gösterir. IP'ye göre dağıtımdaki çarpıklık 6. bölümde ölçüldü.

## 7.6 Performans kararı: broadcast JOIN

Aynı sorguyu iki stratejiyle beşer kez çalıştırdık. İlk turu ısınma sayıp ölçüme katmadık, sonra ikisini sırayla çalıştırdık ki koşullar eşit olsun. Sort-merge'ü `spark.sql.autoBroadcastJoinThreshold=-1` ile zorladık (plan: `kanit/explain-2.txt`).

**Tablo 7.3. JOIN stratejisi: önce ve sonra** (tek bilgisayar, 10 çekirdek, 2.988.051 satır)

| | Önce: sort-merge | Sonra: broadcast |
|---|---:|---:|
| Ortalama süre (5 çalıştırma) | 0,522 sn `[z5_join_sort_merge_sure]` | **0,349 sn** `[z5_join_broadcast_sure]` |
| En kısa – en uzun | 0,482 – 0,585 sn | 0,312 – 0,434 sn |
| Shuffle sayısı (plandaki Exchange) | 4 | **2** |
| Okuma aşamasının yazdığı shuffle | 20,9 MiB | **3,0 KiB** |

**Karar: broadcast.** Sorgu yaklaşık %33 hızlandı. En yavaş broadcast çalıştırması bile en hızlı sort-merge'den kısa, yani fark rastlantı değil.

**Neden hızlı?** Sort-merge'de iki tablo da IP'ye göre yeniden dağıtılıp sıralanıyor, bu da fazladan iki Exchange ve iki Sort demek. Broadcast'te 3 milyon satır yerinde kalıyor, yalnızca 2.000 satırlık tablo kopyalanıyor. İkinci kazanç: trafiğin büyük kısmını birkaç IP ürettiği için (6. bölüm) IP'ye göre dağıtım çarpık olurdu, broadcast bu dağıtımı hiç yapmıyor.

**Ne zaman yanlış olur?** IP tablosu büyürse. Broadcast tabloyu her çalışanın belleğine koyar, milyonlarca IP'de bellek taşabilir. O noktada Spark 10 MB sınırını aşınca sort-merge'e kendiliğinden döner, biz de IP çarpıklığı için 6. bölümdeki tuzlamayı uygulardık.

**Ölçümün sınırı:** Süreler, temiz verinin dosya birleştirmeden önceki düzeninde (5. bölüm) alındı. İki strateji de aynı dosyaları okuduğu için karşılaştırma geçerli. Tek makinede shuffle ağdan geçmiyor, gerçek bir kümede farkın büyümesini bekleriz.
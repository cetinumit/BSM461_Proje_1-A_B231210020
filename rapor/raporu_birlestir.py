"""Ekip bölüm dosyalarından düzenlenebilir rapor taslağını birleştirir."""

import argparse
import re
from pathlib import Path

from markdown import Markdown


HERE = Path(__file__).resolve().parent


def read(name):
    return (HERE / name).read_text(encoding="utf-8").strip()


def body(text):
    return text.split("\n", 1)[1].lstrip()


def cut(text, first, stop):
    start = text.index(first)
    end = text.index(stop, start)
    return text[:start].rstrip() + "\n\n" + text[end:], text[start:end].strip()


def data_dictionary():
    source = (HERE.parent / "analiz/veri_sozlugu.md").read_text(encoding="utf-8")
    schema = source.split("## 1. Olay alanları", 1)[1].split("## 2.", 1)[0]
    fields = ["| Alan | JSON türü | Anlam |", "|---|---|---|"]
    for line in schema.splitlines():
        if line.startswith("| `"):
            fields.append("|" + "|".join(line.split("|")[1:4]) + "|")
    if len(fields) != 10:
        raise ValueError("Veri sözlüğündeki olay şeması beklenen sekiz alanı içermiyor.")
    return "\n".join(fields)


def streaming_terms(text):
    return (text.replace("**Eşik 0,20 (K17).**", "**Seçilen eşik 0,20.**")
            .replace("Toplu verideki 2.874", "İki günlük erken örnekteki 2.874")
            .replace("uyarı = oran > 0,20", "uyarı = oran ≥ 0,20")
            .replace("2 dk, kart koşulunda kaybı sıfırlayan **en kısa** watermark.",
                     "Seçilen 2 dk watermark, kart koşusunda yazılan pencerelerde sıfır fark verdi.")
            .replace("en kötü olay→cevap", "pencere başlangıcından Spark yazımına en uzun süre")
            .replace("En kötü olay→cevap", "Pencere başlangıcından Spark yazımına en uzun süre")
            .replace("**Ortak cümlemiz:** S3'teki pencere sonuçlarında tam bir kez gösterdik (r1, r2, G12 deneyleri); Elasticsearch dahil bütün hat için bu iddiayı kurmuyoruz — ES ile S3 ortak commit kullanmıyor.",
                     "**Teslim garantisinin kapsamı:** r1, r2 ve G12’de karşılaştırılan S3 pencerelerinde eksik ve çift sayım saptanmadı. ES ve S3 ortak commit kullanmadığından ES hedefi ayrıca doğrulanmalıdır."))


def cover(commit):
    return f"""# Web sunucu log analizi ve gösterge paneli

**BSM 461 · Büyük Veriye Giriş**

**Rapor taslağı · ekip onayları ve teslim etiketi bekleniyor**

| Alan | Bilgi |
|---|---|
| Grup ve şube | B231210020 · 1-A (1. öğretim A) |
| Şablon | Şablon 1 · Web sunucu log analizi ve pano |
| Ekip | Alpcan Ekşi (B231210020), Ümit Çetin (B231210070), Hüseyin Yığcı (B231210088) |
| Senaryo | E-ticaret sitesi. Ortalama 300 istek/s, tepe çarpanı 4. |
| Akış hedefi | Cevap en geç 600 sn. Olayların %1’i en fazla 2 dk geç gelir, geç veri kaybı üst sınırı %1. |
| Saklama ve sorgu | Ham veri 365 gün. Servis sorgusu p99 ≤ 200 ms. |
| Depo | [GitHub · BSM461_Proje_1-A_B231210020](https://github.com/cetinumit/BSM461_Proje_1-A_B231210020) |
| Teslim commit’i | {commit or '**[teslim etiketi oluşturulduktan sonra git rev-parse teslim çıktısı]**'} |

Kaynaklar. Ekip bilgileri için *Big Data Proje Roadmapi (v2)*, kapak. [Senaryo kartı](../kanit/senaryo.txt)
"""


def declarations():
    entries = [("Alpcan Ekşi", "k1"), ("Ümit Çetin", "k2"), ("Hüseyin Yığcı", "k3")]
    ai = ["# 12. Yapay zekâ kullanım beyanı"]
    for name, role in entries:
        ai += [f"## {name}", body(read(f"12_yz_beyani_{role}.md"))]
    ai.append(
        "Son rapor hazırlığında Codex, yönerge, kaynak, CSV ve deney kanıtlarını karşılaştırdı; "
        "mimari şemayı sadeleştirdi, ısı haritasını gerçek Spark özetinden üretti, ölçüm betiğini "
        "ve kurulum kontrol listesini hazırladı, bölüm metinlerini birleştirdi ve sayfa düzenini "
        "doğruladı. Bu aşamada sistem veya performans deneyi yürütülmedi. Nihai insan kontrolü "
        "ve ekip onayı 13. bölümde ayrıca kaydedilecektir."
    )
    contribution = ["# 13. Katkı beyanı"]
    for name, role in entries[:2]:
        contribution += [f"## {name}", body(read(f"13_katki_{role}.md")),
                         "**Onay ve tarih:** [Üyenin onayı bekleniyor]"]
    contribution += [
        "## Hüseyin Yığcı",
        "Z0 mimari ve garanti analizi, Z1 ölçek/eşik hesapları, Z6 servis deposu değerlendirmesi, "
        "Z10 veri kalitesi ve KVKK değerlendirmesi ile toplu grafikler, Z11 kırılma tablosu, "
        "hesapların izlenebilirliği ve rapor birleştirme. K1’in toplu/S3/Delta ve K2’nin Kafka, "
        "Spark akış ve Elasticsearch deneylerinin kanıtlarını değerlendirdi ve ortak rapora "
        "bağladı. Deneylerin yürütücülüğü ilgili üyenin katkı beyanında yer alır.",
        "**Onay ve tarih:** [Üyenin onayı bekleniyor]",
    ]
    return "\n\n".join(ai), "\n\n".join(contribution)


REFERENCES = """# 14. Kaynakça

1. Sümeyye Kaynak. *BSM 461 Büyük Veriye Giriş — Dönem Projesi: Ödev Yönergesi*, 2026–2027 Güz. Bölümler 3–10.
2. BSM 461, *Hafta 1 Ders Notu* (H01-ders-notu.pdf), s. 11, §7. Tek makine eşik tablosu.
3. B231210020 ekibi, *Big Data Proje Roadmapi (v2)*. Şablon, ekip, iş bölümü ve teslim akışı.
4. B231210020. [Ölçüm kayıtları](../kanit/olcumler.csv), [türetilmiş hesaplar](../kanit/hesaplar.csv) ve [proje kaynak kodu](https://github.com/cetinumit/BSM461_Proje_1-A_B231210020).
5. Kişisel Verileri Koruma Kurumu. [2022/774 karar özeti, Kanun’un 3. ve 4. maddeleri](https://www.kvkk.gov.tr/Icerik/7571/2022-774) ve [kişisel verilerin silinmesi, yok edilmesi veya anonim hâle getirilmesi](https://www.kvkk.gov.tr/Icerik/2038/kisisel-verilerin-silinmesi-yok-edilmesi-veya-anonim-hale-getirilmesi).
6. Elastic. *Elasticsearch Guide [8.15]*: [The routing field](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/mapping-routing-field.html), [Bulk API](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/docs-bulk.html) ve [Near real-time search](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/near-real-time.html).
7. MongoDB. *Database Manual v7.0*: [Sharding](https://www.mongodb.com/docs/v7.0/sharding/) ve [Atomicity and Transactions](https://www.mongodb.com/docs/v7.0/core/write-operations-atomicity/).
8. Apache Spark. [Spark 3.5.3 Structured Streaming Programming Guide](https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html).
"""


def integrate(commit=None):
    summary = read("02_ozet.md") if (HERE / "02_ozet.md").exists() else "# 2. Özet\n\n[Alpcan’ın özeti bekleniyor.]"
    summary = summary.replace(
        "Oran aşılınca uyarı, senaryo koşulunda en kötü 480 sn'de çıkıyor (sınır 600 sn).",
        "Senaryo koşusunda pencere başlangıcından Spark yazımına en çok 480 sn ölçüldü. Uyarının kullanıcıya ulaşma süresi ölçülmedi."
    ).replace("14 günün her birinde tam bir saat", "14 UTC günün her birinde bir saat")
    architecture, guarantees = cut(read("03_mimari.md"), "**Tablo 3.1.**", "Kit tek fiziksel bilgisayarda")
    architecture = architecture.replace("Laboratuvar mimarisi;", "Laboratuvar mimarisi.").rstrip()
    architecture += "\n\nOk bazındaki garantiler ve ayrıntılı omurga Ek B’dedir."
    guarantees = guarantees.replace("Tablo 3.1.", "Tablo B.1.", 1)

    batch, spark_ui = cut(read("07_toplu_hat.md"), "## 7.5 ", "## 7.6 ")
    batch = batch.replace("## 7.6 ", "## 7.5 ")
    batch += "\n\nSpark UI ekran görüntüleri ve görev zaman çizelgesi Ek C’dedir."
    spark_ui = re.sub(r"(?m)^\*\*Şekil 7\.[23]\..*\n+", "", body(spark_ui))
    spark_ui = (spark_ui.replace("![Spark UI aşama listesi]", "![Şekil C.1 — Spark UI aşama listesi]")
                .replace("![Görev zaman çizelgesi]", "![Şekil C.2 — Spark görev zaman çizelgesi]")
                .replace("![Görev özeti]", "![Şekil C.3 — Spark görev özeti]"))
    streaming = streaming_terms(read("08_akis.md"))
    streaming = streaming.replace("## 8.7 Gecikme: kart sınırı 600 sn", "## 8.7 Pencere gecikmesi ve uyarı hedefi")
    streaming += ("\n\nBu bölümdeki pencere ölçümleri Spark yazım zamanına aittir. "
                  "Gerçek tetikleyiciden kullanıcıya kadar olan süre ayrıca ölçülmelidir.")

    service = read("09a_servis_deposu.md")
    search = body(read("09b_arama.md"))
    search = re.sub(r"(?m)^>[^\n]*(?:Taslak|birleşecek)[^\n]*\n+", "", search)
    search = search.replace("Toplu verinin tamamı (200.000 satır)", "İki günlük erken örneğin 200.000 ham satırı")
    search = search.replace("5xx'ler yol kalıbına göre (ilk 10)", "5xx’ler yol kalıbına göre (ilk 5)")
    search = re.sub(r"(?m)^- Toplama sorgusunun sonucu.*$",
                    "- Erken örnekte en çok 5xx üreten yol kalıbı `/urun/{n}`. Nihai Spark sıralaması, ayrı 14 günlük veriyle Bölüm 7.2’de verilmiştir.", search)
    screenshots_at = search.index("![Şekil 9b.1]")
    screenshots = search[screenshots_at:].replace("Şekil 9b.1", "Şekil C.4").replace("Şekil 9b.2", "Şekil C.5")
    search = search[:screenshots_at].rstrip().replace("Tablo 9b.1", "Tablo 9.2")
    chapter9 = service + "\n\n## 9.2 Arama ve gösterge paneli (Z9)\n\n" + search + "\n\nPano ekran görüntüleri Ek C’dedir."
    ai, contribution = declarations()
    failure = read("11_kirilma.md").replace("600 sn bütçesi aşılır.", "Pencere yazım göstergesi 600 sn sınırını aştı.")
    if "tam hat denenmedi" in failure:
        failure += "\n\n**Bekleyen entegrasyon.** Ümit’in 1.200 olay/s tam hat deneyine ait sonuç ve CSV kaydı doğrulanınca tepe yük satırı güncellenecektir."
    appendix_a = streaming_terms(read("ek_akis_deneyleri.md"))
    appendix_a = (appendix_a.replace("(8. ve 9b bölümleri için)", "(Bölüm 8 ve 9.2)")
                  .replace("(9b'ye)", "(Bölüm 9.2)")
                  .replace("Toplu verinin tamamı (S3 `ham/log/`, 200.000 satır)",
                           "İki günlük erken S3 örneği (`ham/log/`, 200.000 ham satır)"))
    appendix_a = re.sub(r"(?m)^# ", "## ", appendix_a, count=1)
    environment = (HERE.parent / "kanit/ortam.txt").read_text(encoding="utf-8").splitlines()[0].lstrip("# ")
    appendix = f"""# 15. Ekler

{appendix_a}

## Ek B — Ayrıntılı omurga ve garanti tablosu

![Şekil B.1 — Ayrıntılı sistem omurgası](../analiz/k3/grafikler/mimari.png)

**Şekil B.1.** Numara verilmiş bağlantılar ve uygulanan iki Elasticsearch yükleme yolu.

{guarantees}

## Ek C — Arayüz ve ortam kanıtı

{spark_ui}

{screenshots}

![Şekil C.6 — Ortam doğrulama çıktısı](../kanit/ortam.png)

**Şekil C.6.** {environment}. [Ortam bilgileri](../kanit/ortam.txt)

## Ek D — Veri sözlüğü ve deney dosyaları

**Tablo D.1.** Üretici olay şeması.

{data_dictionary()}

IP boyut tablosunda ülke ve kurum türü bulunur. [Tam veri sözlüğü ve kusur örnekleri](../analiz/veri_sozlugu.md)

- Toplu iş: [fiziksel plan](../kanit/explain-1.txt), [Delta geçmişi](../kanit/delta-history.txt), [kesilen yazma](../kanit/atomik-yazma-deneyi.txt), [S3 kesinti günlüğü](../kanit/kirilma-deneyi-s3.log) ve [gün-saat sonuçları](../analiz/sonuc_gun_saat.csv).
- Akış: [Kafka kesintisi (G12)](../kanit/kirilma-deneyi-kafka.md), [r1 ve r2 yeniden başlatma koşuları](../kanit/yeniden-baslatma-deneyi.md), [watermark deneyi](../kanit/watermark-deneyi.md) ve [uyarı gösterimi](../kanit/uyari-gosterimi.md).
- Servis deposu: [arama ve toplama sorguları](../kanit/es-sorgular.md). G17, Spark CSV’lerinin Elasticsearch özet indekslerine aktarımı ve günlük en yüksek 5xx saati sorgusudur.
- [Tüm ölçümler](../kanit/olcumler.csv) ve [matematiksel hesaplar](../kanit/hesaplar.csv). Kaynak satırları rapordaki ölçüm anahtarlarıyla bulunabilir.
"""
    first = [cover(commit), summary, architecture, read("04_olcek.md"), read("05_depolama.md"),
             read("06_bolumleme.md").replace("(K16)", "(Kafka bölüm sayısı analizi)"),
             batch, streaming, chapter9, read("10_veri_kalitesi.md"),
             failure, ai, contribution, REFERENCES]
    text = "\n\n".join(first) + "\n\n" + appendix
    text = re.sub(r"(?m)^>[^\n]*(?:Taslak \(K2\)|birleşecek)[^\n]*\n", "", text)
    return re.sub(r"(?m)^# 9b\.", "# 9.2.", text)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--teslim-commit", help="Ekipçe oluşturulmuş teslim etiketinin tam commit kimliği")
    args = parser.parse_args()
    if args.teslim_commit and not re.fullmatch(r"[a-fA-F0-9]{40}", args.teslim_commit):
        parser.error("Tam commit kimliği 40 onaltılık karakter olmalıdır.")
    text = integrate(args.teslim_commit)
    destination = HERE / "teslim_taslagi.md"
    destination.write_text(text, encoding="utf-8", newline="\n")
    cleaner = re.compile(r"<[^>]+>")
    main_text = text.split("# 15. Ekler", 1)[0]
    words = [len(re.findall(r"\b\w+(?:[.’-]\w+)*\b",
                           cleaner.sub(" ", Markdown(extensions=["tables", "fenced_code"]).convert(section))))
             for section in (main_text, text)]
    print(f"Ana rapor: {words[0]} kelime. Eklerle: {words[1]} kelime.")


if __name__ == "__main__":
    main()

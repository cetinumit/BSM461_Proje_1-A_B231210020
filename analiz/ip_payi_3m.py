# -*- coding: utf-8 -*-
"""IP çarpıklığı 14 günlük 3 milyon satırda da aynı mı? (6. bölümdeki z3_ip_en_buyuk_pay'ın sağlaması)

Ön koşul: s3://ham/log/'da 14 günlük veri olmalı:
  docker compose exec araclar python araclar/uretici.py --grup B231210020 --sablon log --toplu 3000000 --gun 14
  docker compose exec araclar python analiz/ip_payi_3m.py [--kaydet]
(Üretici eski ham veriyi siler; bölümleme ölçümlerine dönmek için 2 günlük 200.000 satırı yeniden üretin.)
Ölçüm, is/bolumleme_olcum.py ile aynı: max(count by ip) / ip'si boş olmayan satır (ham veri, tekrarlar dahil).
"""
import argparse, csv
from datetime import datetime, timezone
import duckdb

ap = argparse.ArgumentParser()
ap.add_argument("--kaydet", action="store_true")
a = ap.parse_args()
c = duckdb.connect()
c.execute("""LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';
             SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1'""")
V = "read_json('s3://ham/log/*/*.jsonl', format='newline_delimited', columns={'ip': 'VARCHAR', 'olay_zamani': 'VARCHAR'})"
toplam, n, farkli, gun = c.execute(f"SELECT count(*), count(ip), count(DISTINCT ip), count(DISTINCT substr(olay_zamani, 1, 10)) FROM {V}").fetchone()
ilk = c.execute(f"SELECT ip, count(*) k FROM {V} WHERE ip IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 10").fetchall()
pay = round(100 * ilk[0][1] / n, 2)
pay10 = round(100 * sum(k for _, k in ilk) / n, 2)
print(f"{toplam:,} satır ({n:,} ip'li), {gun} farklı gün, {farkli} farklı ip")
print(f"en büyük ip payı %{pay} · ilk 10 ip payı %{pay10}")
if a.kaydet:
    t = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    y = f"ip_payi_3m.py: s3://ham/log/ 14 günlük {toplam} satır (uretici --toplu 3000000 --gun 14)"
    OLC = [["z3_3m_toplam_satir", y + ": count()", toplam, "satır"],
           ["z3_3m_ip_farkli_deger", y + ": count(DISTINCT ip)", farkli, "ip"],
           ["z3_3m_ip_en_buyuk_pay", y + ": max(count by ip) / ip'li satır", pay, "%"],
           ["z3_3m_ip_ilk10_pay", y + ": ilk 10 ip / ip'li satır", pay10, "%"]]
    with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows([[t, ad, yon, 1, d, b] for ad, yon, d, b in OLC])
    print(f"✓ {len(OLC)} ölçüm kanit/olcumler.csv'ye eklendi")

# -*- coding: utf-8 -*-
"""Toplu log verisinin (s3://ham/log/) alan profili: tipler, değer kümeleri, dağılım özetleri.
Veri sözlüğündeki (analiz/veri_sozlugu.md) değer aralıkları bu betiğin çıktısından alındı.

  docker compose exec araclar python analiz/alan_profili.py
"""
import json, sys
from collections import Counter

sys.path.insert(0, "/kit/araclar")
from ortak import s3

c = s3()
anahtarlar = [o["Key"] for sayfa in c.get_paginator("list_objects_v2").paginate(Bucket="ham", Prefix="log/")
              for o in sayfa.get("Contents", [])]
olaylar = [json.loads(s) for k in anahtarlar
           for s in c.get_object(Bucket="ham", Key=k)["Body"].read().decode("utf-8").splitlines() if s.strip()]
n = len(olaylar)
print(f"{len(anahtarlar)} dosya · {n:,} satır")
print("tipler (ilk temiz satır):", {k: type(v).__name__ for k, v in next(o for o in olaylar if None not in o.values() and len(o) == 8).items()})
for alan in ["yontem", "durum", "ajan"]:
    print(f"{alan}: {Counter(o.get(alan) for o in olaylar).most_common()}")
yol = Counter(o.get("yol") for o in olaylar)
print(f"yol: {len(yol)} farklı değer · en sık 5: {yol.most_common(5)}")
print(f"ip: {len(set(o.get('ip') for o in olaylar))} farklı değer (None dahil)")


def ozet(ad, degerler):
    d = sorted(degerler)
    print(f"{ad}: en az {d[0]} · medyan {d[len(d) // 2]} · p99 {d[int(len(d) * 0.99)]} · en çok {d[-1]}")


ozet("bayt", [o["bayt"] for o in olaylar if isinstance(o.get("bayt"), int)])
ozet("sure_ms", [o["sure_ms"] for o in olaylar if isinstance(o.get("sure_ms"), (int, float))])
z = sorted(o["olay_zamani"] for o in olaylar)
print(f"olay_zamani: {z[0]} … {z[-1]}")
bot = sum(1 for o in olaylar if str(o.get("ajan")).startswith(("Googlebot", "curl")))
print(f"bot ajanı (Googlebot/curl): {bot:,} satır (%{bot / n * 100:.2f})")

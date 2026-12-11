#!/usr/bin/env bash
# Z11 kırılma deneyi 2: toplu iş Delta'ya yazarken S3 durursa ne olur?
#   bash analiz/kirilma_s3.sh --kaydet   # önce is/toplu_is.py çalışmış olmalı
# İki koşul: (1) varsayilan: S3 istemcisi uzun süre yeniden dener · (2) hizli_hata: yeniden deneme 1'e indirilir
# Kanıt: kanit/kirilma-deneyi-s3.log · ölçümler kanit/olcumler.csv
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
KESINTI=60                                   # S3 kaç saniye kapalı kalsın
TABLO=s3a://tablolar/deney_s3                # deney tablosu; projenin asıl tablosuna dokunulmaz
LOG=kanit/kirilma-deneyi-s3.log
CSV=kanit/olcumler.csv
GECICI=$(mktemp -d)
: > "$LOG"

olay() { echo "$(date -u +%H:%M:%S) UTC  $*" | tee -a "$LOG"; }
olc()  { olay "  ÖLÇÜM $1 = $3 $4"; echo "$(date -u '+%Y-%m-%d %H:%M'),$1,kirilma_s3.sh: $2,1,$3,$4" >> "$GECICI/olcum.csv"; }

# Toplu yazma işi: 2.988.051 satırı tablonun üstüne yazar (2 çekirdek: durdurmaya zaman kalsın)
yaz() { docker compose exec -T spark spark-submit --master 'local[2]' --driver-memory 2g "$@" is/delta_deneyi.py --yaz delta $TABLO; }

# Delta günlüğünden: kaç sürüm var, son sürümde kaç satır okunuyor?
durum() {
  docker compose exec -T araclar python - <<'PY'
import sys, json; sys.path.insert(0, "/kit/araclar")
from ortak import s3
c, satir, surum = s3(), {}, 0
for sayfa in c.get_paginator("list_objects_v2").paginate(Bucket="tablolar", Prefix="deney_s3/_delta_log/"):
    for o in sorted(sayfa.get("Contents", []), key=lambda o: o["Key"]):
        if not o["Key"].endswith(".json"):
            continue
        surum += 1
        for l in c.get_object(Bucket="tablolar", Key=o["Key"])["Body"].read().decode().splitlines():
            e = json.loads(l)
            if "add" in e:
                satir[e["add"]["path"]] = json.loads(e["add"]["stats"])["numRecords"]
            if "remove" in e:
                satir.pop(e["remove"]["path"], None)
print(surum, sum(satir.values()))
PY
}

# Yeni veri dosyaları S3'te belirene kadar bekler: iş tam yazmanın ortasında olsun
yazma_baslasin() {
  docker compose exec -T araclar python - <<'PY'
import sys, time; sys.path.insert(0, "/kit/araclar")
from ortak import s3
c = s3()
def say():
    return sum(o["Key"].endswith(".parquet") for s in c.get_paginator("list_objects_v2").paginate(Bucket="tablolar", Prefix="deney_s3/")
               for o in s.get("Contents", []))
ilk, son = say(), time.time() + 120
while say() < ilk + 5 and time.time() < son:
    time.sleep(0.1)
PY
}

deney() {
  ad=$1; shift
  olay ""; olay "=== DENEY: $ad ($*)"
  read -r v0 n0 <<< "$(durum)"; olay "önce: $v0 sürüm, $n0 satır"
  olay "yazma işi başladı (overwrite)"
  ( yaz "$@" > "$GECICI/is.log" 2>&1; echo $? > "$GECICI/cikis"; date +%s > "$GECICI/bitis" ) &
  yazma_baslasin
  t_dur=$(date +%s); olay "S3 DURDURULUYOR: docker compose stop s3"
  docker compose stop s3 > /dev/null 2>&1; olay "S3 durdu, $KESINTI sn bekleniyor"
  sleep $KESINTI
  olay "S3 BAŞLATILIYOR: docker compose start s3"
  docker compose start s3 > /dev/null 2>&1
  until [ "$(docker inspect -f '{{.State.Health.Status}}' bsm461-s3)" = healthy ]; do sleep 1; done
  olay "S3 healthy (denetim yalnızca ana sunucuya bakıyor)"
  until curl -s -o /dev/null http://localhost:8333; do sleep 1; done      # S3 kapısı gerçekten yanıt verene kadar
  t_acik=$(date +%s); olay "S3 istek kabul ediyor"
  wait
  olay "yazma işi bitti: çıkış kodu $(cat "$GECICI/cikis")"
  grep -hE 'Exception:.*(refused|UnknownHost|HTTP request)' "$GECICI/is.log" | cut -c1-300 | awk '!g[$0]++' | head -3 | while read -r s; do olay "  HATA: $s"; done
  read -r v1 n1 <<< "$(durum)"; olay "sonra: $v1 sürüm, $n1 satır"
  olc "z11_s3_${ad}_kapali" "S3 stop komutundan istek kabul edene kadar" $((t_acik - t_dur)) sn
  olc "z11_s3_${ad}_cikis" "yazma işinin çıkış kodu (0 = başarılı)" "$(cat "$GECICI/cikis")" kod
  olc "z11_s3_${ad}_bitis" "S3 stop komutundan işin bitmesine/çökmesine kadar" $(($(cat "$GECICI/bitis") - t_dur)) sn
  olc "z11_s3_${ad}_yeni_surum" "deneyde eklenen Delta sürümü" $((v1 - v0)) sürüm
  olc "z11_s3_${ad}_satir" "deneyden sonra tabloda okunan (önce $n0)" "$n1" satır
}

olay "HAZIRLIK: sağlam tablo yazılıyor (kesintisiz süre ölçülüyor)"
t0=$(date +%s); yaz > /dev/null 2>&1; olc z11_s3_kesintisiz_yazma "aynı yazma işi; kesinti yok; Spark açılışı dahil" $(($(date +%s) - t0)) sn
deney varsayilan --conf spark.hadoop.fs.s3a.attempts.maximum=20
deney hizli_hata --conf spark.hadoop.fs.s3a.attempts.maximum=1 --conf spark.hadoop.fs.s3a.retry.limit=1

olay ""; olay "=== TOPARLANMA: çöken iş elle yeniden çalıştırılıyor"
yaz > /dev/null 2>&1; olay "çıkış kodu $?"
read -r v n <<< "$(durum)"; olay "son durum: $v sürüm, $n satır"
olc z11_s3_toparlanma_satir "çöken iş yeniden çalıştırılınca tabloda okunan" "$n" satır

if [ "${1:-}" = "--kaydet" ]; then
  cat "$GECICI/olcum.csv" >> "$CSV"; echo "✓ $(grep -c . "$GECICI/olcum.csv") ölçüm $CSV dosyasına eklendi"
fi
rm -rf "$GECICI"
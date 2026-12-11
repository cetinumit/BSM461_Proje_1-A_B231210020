#!/usr/bin/env bash
# Z11 kırılma deneyi 6: yük tepeye çıkınca akış hattı nerede kırılır?
#   bash analiz/kirilma_tepe_yuk.sh --kaydet          # yaklaşık 22 dakika
# Üç koşu, her biri temiz konu ve temiz checkpoint ile:
#   tepe-1x          saniyede 1.200 olay (senaryo tepesi: 300 × 4)
#   tepe-10x         saniyede 12.000 olay hedefi (tepenin 10 katı)
#   tepe-10x-rocksdb aynı yük, aynı 1 GB bellek; akış durumu RocksDB'de tutulur
# Kanıt: kanit/kirilma-deneyi-tepe-yuk.log · kanit/akis-ilerleme-tepe-*.jsonl · ölçümler kanit/olcumler.csv
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
KONU=web-loglari-tepe
LOG=kanit/kirilma-deneyi-tepe-yuk.log
CSV=kanit/olcumler.csv
KAYDET="${1:-}"
GECICI=$(mktemp -d)
ROCKSDB=org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
: > "$LOG"

olay() { echo "$(date -u +%H:%M:%S) UTC  $*" | tee -a "$LOG"; }
olc()  { olay "  ÖLÇÜM $1 = $3 $4"; echo "$(date -u '+%Y-%m-%d %H:%M'),z11_$1,kirilma_tepe_yuk.sh: $2,1,$3,$4" >> "$GECICI/olcum.csv"; }

# deney AD HIZ ÜRETİCİ_SN AKIŞ_SN [spark-submit ek ayarları]
deney() {
  ad=$1; hiz=$2; usn=$3; asn=$4; shift 4
  kisa=${ad//-/_}; ilerleme=kanit/akis-ilerleme-$ad.jsonl
  olay ""; olay "=== DENEY: $ad (hedef $hiz olay/s) $*"
  rm -f "$ilerleme"
  docker compose exec -T araclar python - "$ad" <<'PY'
import sys; sys.path.insert(0, "/kit/araclar")
from ortak import s3
c, ad = s3(), sys.argv[1]
for on in (f"akis/log/{ad}/", f"_checkpoint/log/{ad}/"):          # önceki denemenin çıktısı ve checkpoint'i
    for s in c.get_paginator("list_objects_v2").paginate(Bucket="islenmis", Prefix=on):
        for o in s.get("Contents", []):
            c.delete_object(Bucket="islenmis", Key=o["Key"])
PY
  docker compose exec -T araclar python analiz/konu_sifirla.py --konu $KONU --bolum 6 > /dev/null 2>&1
  ( docker compose exec -T spark spark-submit "$@" is/akis_log.py --cikti s3 --deney "$ad" --konu $KONU --sure "$asn" > "$GECICI/akis.log" 2>&1
    date +%s > "$GECICI/akis.bitis" ) &
  sleep 40
  t0=$(date +%s); olay "üretici başladı"
  docker compose exec -T araclar python -u araclar/uretici.py --grup B231210020 --sablon log --konu $KONU --hiz "$hiz" --sure "$usn" > "$GECICI/uretici.log" 2>&1
  t1=$(date +%s)
  gon=$(grep -o '✓ toplam [0-9.]* olay' "$GECICI/uretici.log" | grep -o '[0-9.]*' | tr -d '.')
  olay "üretici bitti: $gon olay, $((t1 - t0)) sn"
  wait
  olc "${kisa}_gonderilen" "üreticinin gönderdiği" "$gon" olay
  olc "${kisa}_gercek_hiz" "gönderilen / üretici süresi" $((gon / (t1 - t0))) olay/s
  if grep -q OutOfMemoryError "$GECICI/akis.log"; then
    olay "AKIŞ İŞİ ÇÖKTÜ: $(grep -m1 OutOfMemoryError "$GECICI/akis.log")"
    olc "${kisa}_cokme" "üretici başladıktan akış işinin çökmesine kadar (OutOfMemoryError)" $(($(cat "$GECICI/akis.bitis") - t0)) sn
  elif grep -q "sn doldu" "$GECICI/akis.log"; then olay "akış işi çökmeden süresini tamamladı"
  else olay "AKIŞ İŞİ BAŞKA NEDENLE BİTTİ: $(grep -m1 -E 'ERROR|Exception' "$GECICI/akis.log" | cut -c1-200)"
  fi
  # Spark'ın ilerleme günlüğünden: tam dolu yığınlar (30 sn tetik) ne kadar sürdü?
  read -r satir orta enuzun <<< "$(docker compose exec -T araclar python - "/kit/$ilerleme" "$((hiz * 20))" <<'PY'
import json, statistics, sys
y = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8")]
y = [x for x in y if x["sorgu"] in ("hata_orani", "yavas_yol") and x["numInputRows"] >= int(sys.argv[2])]
s = [x["batchDuration_ms"] / 1000 for x in y]
print(max((x["numInputRows"] for x in y), default=0), round(statistics.median(s), 1) if s else 0, round(max(s), 1) if s else 0)
PY
)"
  olc "${kisa}_yigin_satir" "en büyük yığın" "$satir" satır
  olc "${kisa}_yigin_orta" "dolu yığınların ortanca süresi (tetik 30 sn)" "$orta" sn
  olc "${kisa}_yigin_max" "dolu yığınların en uzunu (tetik 30 sn)" "$enuzun" sn
}

# Kayıp var mı? Kafka'nın tamamını yeniden sayıp akışın yazdığı pencerelerle karşılaştırır
kayip() {
  ad=$1; kisa=${ad//-/_}
  docker compose exec -T spark spark-submit --driver-memory 3g is/akis_ozet.py --deney "$ad" --konu $KONU > "$GECICI/ozet.txt" 2>&1
  al() { grep -m1 "· $1:" "$GECICI/ozet.txt" | awk '{print $3}'; }
  olc "${kisa}_pencere_beklenen" "yazılan kayan pencerelerde beklenen toplam" "$(al kayan_pencere_beklenen_toplam)" olay
  olc "${kisa}_pencere_max_fark" "yazılan kayan pencerelerde en büyük fark (0 = kayıp yok)" "$(al kayan_pencere_max_fark)" olay
  olc "${kisa}_cevap_max" "pencere başlangıcından yazılmasına en uzun süre" "$(al gecikme_baslangic_max)" sn
}

deney tepe-1x 1200 240 490
kayip tepe-1x
deney tepe-10x 12000 180 330
deney tepe-10x-rocksdb 12000 180 480 --conf spark.sql.streaming.stateStore.providerClass=$ROCKSDB
kayip tepe-10x-rocksdb

if [ "$KAYDET" = "--kaydet" ]; then
  cat "$GECICI/olcum.csv" >> "$CSV"; echo "✓ $(grep -c . "$GECICI/olcum.csv") ölçüm $CSV dosyasına eklendi"
fi
rm -rf "$GECICI"
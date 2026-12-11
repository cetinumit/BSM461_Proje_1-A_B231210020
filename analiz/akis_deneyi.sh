#!/usr/bin/env bash
# Akış deneyi çalıştırıcı (G11): temiz konu → akış işi → üretici → (isteğe bağlı: işi kill -9 ile öldür, yeniden başlat)
# → iş durunca is/akis_ozet.py ile ölçüm.
#
#   bash analiz/akis_deneyi.sh <deney> <konu> <uretici_sure_sn> "<üretici ek argümanları>" [oldur_sn] [cikti_klasoru] ["<akış işi ek argümanları>"]
# Örnekler (depo kökünden, Git Bash / WSL):
#   bash analiz/akis_deneyi.sh w-kart  web-loglari-w1 600 ""
#   bash analiz/akis_deneyi.sh w-gec30 web-loglari-w2 600 "--gec-orani 0.3"
#   bash analiz/akis_deneyi.sh r1      web-loglari-r1 600 "" 240      # 240. sn'de işi öldür, 60 sn sonra yeniden başlat
#   OLDUR_FAZ=6 bash analiz/akis_deneyi.sh r2 web-loglari-r2 600 "" 240   # tetikten 6 sn sonra öldür (yığın ortası)
#   bash analiz/akis_deneyi.sh es1     web-loglari-e1 300 "" 0 deney-es1 "--es"          # sonuçlar Elasticsearch'e de
set -u
DENEY="$1"; KONU="$2"; US="$3"; EK="$4"; OLDUR="${5:-0}"; OUT="${6:-deney-$DENEY}"; IS_EK="${7:-}"
mkdir -p "$OUT"
export MSYS_NO_PATHCONV=1
zd() { while IFS= read -r l; do printf '%s %s\n' "$(date -u '+%H:%M:%S')" "$l"; done; }
olay() { printf '%s [DENEY] %s\n' "$(date -u '+%H:%M:%S')" "$*" | tee -a "$OUT/olaylar.log"; }
JS=$((US + 40 + 240))                     # iş, üretici bittikten sonra 4 dk daha çalışsın (son pencereler kapansın)

olay "konu sıfırlanıyor: $KONU"
docker compose exec -T araclar python analiz/konu_sifirla.py --konu "$KONU" 2>&1 | zd >> "$OUT/olaylar.log"
olay "akış işi başlıyor: --deney $DENEY --konu $KONU --sure $JS"
( docker compose exec -T spark spark-submit is/akis_log.py --cikti s3 --deney "$DENEY" --konu "$KONU" --sure "$JS" $IS_EK 2>&1 | zd > "$OUT/akis.log" ) &
AKIS=$!
sleep 40
olay "üretici başlıyor: --hiz 50 --sure $US $EK"
( docker compose exec -T araclar python -u araclar/uretici.py --grup B231210020 --sablon log --konu "$KONU" --hiz 50 --sure "$US" $EK 2>&1 | zd > "$OUT/uretici.log" ) &
URETICI=$!

if [ "$OLDUR" -gt 0 ]; then
  sleep "$OLDUR"
  # OLDUR_FAZ=N verilirse öldürmeyi tetik sınırından (:00/:30) N sn sonraya kaydır → yığının ortasında ölsün
  if [ -n "${OLDUR_FAZ:-}" ]; then while [ $(( 10#$(date -u +%S) % 30 )) -ne "$OLDUR_FAZ" ]; do sleep 0.5; done; fi
  olay "AKIŞ İŞİ ÖLDÜRÜLÜYOR (kill -9, yığın ortasında olabilir)"
  docker compose exec -T spark bash -c "pkill -9 -f -- '[-]-deney $DENEY' ; sleep 2; pgrep -f -- '[-]-deney $DENEY' || echo 'süreç kalmadı'" 2>&1 | zd >> "$OUT/olaylar.log"
  wait "$AKIS"
  sleep 60
  KALAN=$((US + 40 - OLDUR - 60 + 240))
  olay "akış işi AYNI checkpoint ile yeniden başlıyor (--sure $KALAN)"
  ( docker compose exec -T spark spark-submit is/akis_log.py --cikti s3 --deney "$DENEY" --konu "$KONU" --sure "$KALAN" $IS_EK 2>&1 | zd > "$OUT/akis2.log" ) &
  AKIS=$!
fi

wait "$URETICI"
GON=$(grep -o '✓ toplam [0-9.]* olay' "$OUT/uretici.log" | tail -1 | grep -o '[0-9.]*' | tr -d '.')
olay "üretici bitti: gönderilen $GON"
wait "$AKIS"
olay "akış işi bitti; ölçülüyor"
docker compose exec -T spark spark-submit is/akis_ozet.py --deney "$DENEY" --konu "$KONU" --gonderilen "$GON" --kaydet \
  --ornek "kanit/akis-ozet-$DENEY.txt" 2>&1 | grep -v -E 'WARN|^\s*$' | zd > "$OUT/ozet.log"
olay "bitti"

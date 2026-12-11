#!/usr/bin/env bash
# Z11 kırılma deneyi — Kafka durursa üretici ve akış işi ne yapar? (G12)
#
#   bash analiz/kirilma_kafka.sh [deney_adi] [cikti_klasoru]      (depo kökünden; Git Bash / WSL / Linux)
#
# Akış: temiz konu → akış işi (s3, earliest) → üretici --hiz 50 --sure 600 → 180 sn sonra
#       `docker compose stop kafka` → 60 sn → `docker compose start kafka` → sağlıklı olana kadar ölç →
#       üretici biter → iş kendi süresi dolunca durur. Her satır UTC zaman damgalı.
# Sonra:  docker compose exec spark spark-submit is/akis_ozet.py --deney <ad> --gonderilen <N> --kaydet
set -u
DENEY="${1:-g12}"
OUT="${2:-kirilma-$DENEY}"
mkdir -p "$OUT"
export MSYS_NO_PATHCONV=1
zd() { while IFS= read -r l; do printf '%s %s\n' "$(date -u '+%H:%M:%S')" "$l"; done; }
olay() { printf '%s [DENEY] %s\n' "$(date -u '+%H:%M:%S')" "$*" | tee -a "$OUT/olaylar.log"; }

olay "konu sıfırlanıyor"
docker compose exec -T araclar python analiz/konu_sifirla.py 2>&1 | zd >> "$OUT/olaylar.log"

olay "akış işi başlıyor (deney=$DENEY, --sure 1080)"
( docker compose exec -T spark spark-submit is/akis_log.py --cikti s3 --deney "$DENEY" --sure 1080 2>&1 | zd > "$OUT/akis.log" ) &
AKIS=$!
sleep 40

olay "üretici başlıyor (--hiz 50 --sure 600)"
( docker compose exec -T araclar python -u araclar/uretici.py --grup B231210020 --sablon log --hiz 50 --sure 600 2>&1 | zd > "$OUT/uretici.log" ) &
URETICI=$!
sleep 180

olay "KAFKA DURDURULUYOR: docker compose stop kafka"
docker compose stop kafka 2>&1 | zd >> "$OUT/olaylar.log"
olay "kafka durdu"
sleep 60

olay "KAFKA BAŞLATILIYOR: docker compose start kafka"
docker compose start kafka 2>&1 | zd >> "$OUT/olaylar.log"
olay "start komutu döndü"
until [ "$(docker inspect -f '{{.State.Health.Status}}' bsm461-kafka 2>/dev/null)" = "healthy" ]; do sleep 1; done
olay "kafka sağlıklı (healthy)"

wait "$URETICI"
olay "üretici bitti: $(grep -o '✓ toplam [0-9.]* olay' "$OUT/uretici.log" | tail -1)"
wait "$AKIS"
olay "akış işi bitti"

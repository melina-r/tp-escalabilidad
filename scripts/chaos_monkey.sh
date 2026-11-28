#!/usr/bin/env bash
# Mata containers  del TP al azar cada INTERVAL segundos.
# El monitor debería revivirlos, el pipeline debería tolerarlo.
INTERVAL=${CHAOS_INTERVAL:-10}
EXCLUDE="rabbitmq|monitor|client"

echo "[CHAOS] Intrvalo: ${INTERVAL}s | Excluidos: ${EXCLUDE}"

while true; do
    target=$(docker ps \
        --filter "label=com.docker.compose.project=tp-escalabilidad" \
        --format "{{.Names}}" | grep -vE "${EXCLUDE}" | shuf -n 1)
    if [ -n "$target" ]; then
        echo "[CHAOS] $(date +%T) Matando $target"
        docker kill $target >/dev/null
    fi
    sleep $INTERVAL
done
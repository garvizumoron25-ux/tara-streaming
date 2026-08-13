#!/usr/bin/env bash

set -euo pipefail

JOBMANAGER_HOST="${FLINK_JOBMANAGER_HOST:-jobmanager}"
JOBMANAGER_PORT="${FLINK_JOBMANAGER_PORT:-8081}"

JAR="/opt/flink/usrlib/tara-streaming-flink.jar"
MAIN_CLASS="com.tara.streaming.TaraStreamingJob"

echo "[submit-job] Esperando JobManager en ${JOBMANAGER_HOST}:${JOBMANAGER_PORT}..."

until (echo > /dev/tcp/${JOBMANAGER_HOST}/${JOBMANAGER_PORT}) >/dev/null 2>&1
do
    sleep 2
done

echo "[submit-job] JobManager disponible."

sleep 3

echo "[submit-job] Verificando JAR..."

test -s "${JAR}"

echo "[submit-job] Enviando TaraStreamingJob..."

exec /opt/flink/bin/flink run -d \
    -m "${JOBMANAGER_HOST}:${JOBMANAGER_PORT}" \
    -c "${MAIN_CLASS}" \
    "${JAR}"

#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${PORT:-15050}"
CLIENTS="${CLIENTS:-5}"
MESSAGES="${MESSAGES:-4}"
SERVER_LOG="${ROOT_DIR}/build/server.log"

mkdir -p "${ROOT_DIR}/build"
"${ROOT_DIR}/bin/netpulse_server" --port "${PORT}" --no-udp >"${SERVER_LOG}" 2>&1 &
SERVER_PID=$!

cleanup() {
  kill "${SERVER_PID}" >/dev/null 2>&1 || true
  wait "${SERVER_PID}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

sleep 1

pids=()
for i in $(seq 1 "${CLIENTS}"); do
  "${ROOT_DIR}/bin/netpulse_client" --host 127.0.0.1 --port "${PORT}" \
    --name "sim_${i}" --messages "${MESSAGES}" --delay-ms 50 \
    >"${ROOT_DIR}/build/client_${i}.log" 2>&1 &
  pids+=("$!")
done

for pid in "${pids[@]}"; do
  wait "${pid}"
done

sleep 1

echo "Simulation complete: ${CLIENTS} clients x ${MESSAGES} messages"
echo "Server log: ${SERVER_LOG}"
grep -E '"event":"(client_joined|message_route|metrics|client_left)"' "${SERVER_LOG}" | tail -20 || true

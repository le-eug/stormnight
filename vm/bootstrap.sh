#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${REPO_ROOT}/.devcontainer/money-module-docker-compose.yml"
MM_PORT="${MM_PORT:-6767}"

if ! command -v docker >/dev/null 2>&1; then
  echo "Error: docker is not installed or not in PATH." >&2
  exit 1
fi

if ! docker compose version >/dev/null 2>&1; then
  echo "Error: docker compose plugin is not available." >&2
  exit 1
fi

echo "[1/2] Starting TigerBeetle..."
docker compose -f "${COMPOSE_FILE}" up -d --build warchest-tigerbeetle

echo "[2/2] Building and starting money_module (io_uring WAL + gRPC)..."
docker compose -f "${COMPOSE_FILE}" up -d --build money_module

# Wait on the container healthcheck, which probes the server's own listener.
# Probing the published host port is not enough: Docker's port proxy accepts
# connections before the server has replayed its WAL and reached TigerBeetle.
WAIT_SECONDS="${MM_STARTUP_TIMEOUT:-180}"
echo "Waiting up to ${WAIT_SECONDS}s for money_module to report healthy on port ${MM_PORT}..."
CONTAINER_ID="$(docker compose -f "${COMPOSE_FILE}" ps -q money_module)"
for _ in $(seq 1 "${WAIT_SECONDS}"); do
  health="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{end}}' "${CONTAINER_ID}" 2>/dev/null || true)"
  if [ "${health}" = "healthy" ]; then
    echo "money_module is up and listening on port ${MM_PORT}."
    echo "Logs: docker compose -f ${COMPOSE_FILE} logs -f money_module"
    exit 0
  fi
  sleep 1
done

echo "Error: money_module did not become healthy within ${WAIT_SECONDS}s (last status: ${health:-unknown})." >&2
docker compose -f "${COMPOSE_FILE}" logs --tail=50 money_module warchest-tigerbeetle >&2
exit 1

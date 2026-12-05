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

echo "Waiting for money_module gRPC server on port ${MM_PORT}..."
for i in $(seq 1 30); do
  if (echo >/dev/tcp/127.0.0.1/"${MM_PORT}") >/dev/null 2>&1; then
    echo "money_module is up and listening on port ${MM_PORT}."
    echo "Logs: docker compose -f ${COMPOSE_FILE} logs -f money_module"
    exit 0
  fi
  if [ "$i" -eq 30 ]; then
    echo "Error: money_module did not start listening on port ${MM_PORT}." >&2
    docker compose -f "${COMPOSE_FILE}" logs --tail=50 money_module >&2
    exit 1
  fi
  sleep 1
done

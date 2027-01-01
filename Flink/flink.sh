#!/usr/bin/env bash
# Start/stop the existing Flink containers (create them first with `docker compose up`
# from the project root). Other services in compose.yaml are left alone.
# Usage: flink start | flink stop
set -euo pipefail

cd "$(dirname "$(realpath "$0")")/.."                 # project root, from any dir and via symlink
export PATH="/usr/local/bin:/opt/homebrew/bin:$PATH"  # SSH sessions don't load your profile

FLINK_SERVICES=(flink-jobmanager flink-taskmanager)

case "${1:-}" in
  start) docker compose start "${FLINK_SERVICES[@]}" ;;
  stop)  docker compose stop "${FLINK_SERVICES[@]}" ;;
  *)     echo "Usage: flink start | flink stop" >&2; exit 1 ;;
esac

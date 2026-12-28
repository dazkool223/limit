#!/usr/bin/env bash
# Runs the load test while breaking Redis halfway through.
#
#   ./demo.sh          kill Redis   (connections fail)
#   ./demo.sh pause    freeze Redis (connections hang, the nastier failure)
set -euo pipefail
cd "$(dirname "$0")"

case "${1:-kill}" in
  kill)  break_it=kill;  fix_it=start ;;
  pause) break_it=pause; fix_it=unpause ;;
  *) echo "usage: $0 [kill|pause]" >&2; exit 2 ;;
esac

docker compose --progress quiet up -d --build --wait

# `compose run` puts the terminal in raw mode, so a newline needs its own \r.
say() { printf '\033[1;31m>>> %s\033[0m\r\n' "$1"; }

(
  sleep 13
  say "docker compose $break_it redis"
  docker compose "$break_it" redis >/dev/null 2>&1
  sleep 14
  say "docker compose $fix_it redis"
  docker compose "$fix_it" redis >/dev/null 2>&1
) &
chaos=$!
# Leave Redis running even if the test is interrupted.
trap 'kill $chaos 2>/dev/null || true; docker compose "$fix_it" redis >/dev/null 2>&1 || true' EXIT

docker compose --progress quiet run --rm loadtest shared -duration 40s -outages 1 -csv /data/outage.csv

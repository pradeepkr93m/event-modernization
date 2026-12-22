#!/usr/bin/env bash
# Runs every measured scenario in README "Results", writing results/<name>.json.
# Needs the image built (docker compose --profile after build after-order) and `npm run build`.
# One architecture runs at a time so the two never compete for CPU.
set -euo pipefail
cd "$(dirname "$0")/.."
DC=${COMPOSE:-docker compose}
export COMPOSE="$DC"
RATE=${RATE:-100}
run() { node dist/tools/scenario.js --rate "$RATE" "$@"; }

up() { $DC --profile before --profile after down --remove-orphans >/dev/null 2>&1 || true; COMPOSE_PROFILES=$1 $DC up -d --wait; sleep 5; }

if [[ "${ONLY:-}" != "before" ]]; then
  up after
  run --arch after --name after-baseline --duration 60
  run --arch after --name after-payment-down --duration 150 --fault down --target after-payment --fault-at 30 --fault-for 60
  run --arch after --name after-notification-down --duration 150 --fault down --target after-notification --fault-at 30 --fault-for 60
  run --arch after --name after-notification-slow --duration 150 --fault slow --target after-notification --fault-at 30 --fault-for 60 --latency-ms 2000
  run --arch after --name after-payment-errors --duration 150 --fault error --target after-payment --fault-at 30 --fault-for 60 --replay
fi
if [[ "${ONLY:-}" != "after" ]]; then
  up before
  run --arch before --name before-baseline --duration 60
  run --arch before --name before-payment-down --duration 150 --fault down --target before-payment --fault-at 30 --fault-for 60
  run --arch before --name before-notification-down --duration 150 --fault down --target before-notification --fault-at 30 --fault-for 60
  run --arch before --name before-notification-slow --duration 150 --fault slow --target before-notification --fault-at 30 --fault-for 60 --latency-ms 2000
  run --arch before --name before-payment-errors --duration 150 --fault error --target before-payment --fault-at 30 --fault-for 60
fi
node dist/tools/summary.js

#!/usr/bin/env bash
# Stops everything the demo started:   bash demo/stop_demo.sh
source "$(dirname "$0")/common.sh"
docker rm -f hive4 mongo7 >/dev/null 2>&1 && ok "Hive and MongoDB containers removed"
pkill -f kafka.Kafka 2>/dev/null && ok "Kafka broker stopped" || warn "Kafka was not running (or runs via brew services: brew services stop kafka)"
echo "PostgreSQL left running (stop with: brew services stop postgresql@16)."

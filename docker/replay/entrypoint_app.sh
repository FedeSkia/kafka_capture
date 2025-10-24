#!/bin/sh
set -e

# Map container 127.0.0.1:9092 -> host.docker.internal:9092 on macOS
if [ "${USE_LOCALHOST_TUNNEL:-true}" = "true" ]; then
  TARGET="${TUNNEL_TARGET:-host.docker.internal:9092}"
  echo ">> Starting TCP tunnel 127.0.0.1:9092 -> ${TARGET}"
  socat TCP-LISTEN:9092,fork,reuseaddr TCP:${TARGET} &
fi

# Run replay
exec poetry run python -m replay.replay_kcat "$@"

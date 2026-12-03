#!/usr/bin/env bash
# Readiness probe: succeeds when GET /health returns 200 (topics created, poller + publisher running).
set -euo pipefail
exec 3<>"/dev/tcp/127.0.0.1/${METRICS_PORT:-8089}"
printf 'GET /health HTTP/1.0\r\nHost: localhost\r\n\r\n' >&3
head -n 1 <&3 | grep -q ' 200 '

#!/usr/bin/env bash
# Mac ↔ H200 서버 SSH 터널
#   서버 127.0.0.1 의 CloudCore 포트(10000·10002·10004)와 중앙 API(6550), 중앙 MQTT 입구(11883, 5장), 레지스트리 입구(15000, 6장), remote write 입구(19090, 7장)를 Mac 127.0.0.1 로 끌어온다
#   Mac 의 EdgeCore 컨테이너는 host.docker.internal:<포트> 로 붙는다(Docker Desktop 이 Mac 루프백으로 넘겨 준다)
# 사용: ./tunnel.sh up | down | status
set -euo pipefail
HOST=h200
PIDFILE="${TMPDIR:-/tmp}/cl-al-ops-tunnel.pid"
PORTS=(10000 10002 10004 6550 11883 15000 19090)

case "${1:-status}" in
  up)
    if [ -f "$PIDFILE" ] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null; then echo "이미 열려 있다(pid $(cat "$PIDFILE"))"; exit 0; fi
    ARGS=()
    for p in "${PORTS[@]}"; do ARGS+=(-L "127.0.0.1:${p}:127.0.0.1:${p}"); done
    ssh -f -N -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 -o ServerAliveCountMax=3 "${ARGS[@]}" "$HOST"
    pgrep -n -f "ssh -f -N .*127.0.0.1:10000:127.0.0.1:10000.* $HOST" > "$PIDFILE"
    echo "터널 열림(pid $(cat "$PIDFILE"))"
    ;;
  down)
    if [ -f "$PIDFILE" ]; then kill "$(cat "$PIDFILE")" 2>/dev/null || true; rm -f "$PIDFILE"; fi
    echo "터널 닫힘"
    ;;
  status)
    if [ -f "$PIDFILE" ] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null; then echo "열림(pid $(cat "$PIDFILE"))"; else echo "닫힘"; fi
    ;;
esac

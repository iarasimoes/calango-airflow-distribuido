#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ ! -f evidencias/autoscaler.pid ]]; then
  echo 'Sem PID registrado.'; exit 0
fi
PID=$(cat evidencias/autoscaler.pid)
if kill -0 "$PID" 2>/dev/null; then
  if [[ -r "/proc/$PID/cmdline" ]] && \
     tr '\0' ' ' < "/proc/$PID/cmdline" | grep -q 'scripts/autoscaler.py'; then
    kill -TERM "$PID"
    echo "Solicitado encerramento do autoscaler PID=$PID."
  else
    echo "PID $PID nao corresponde ao autoscaler; nenhuma acao executada."
  fi
fi
rm -f evidencias/autoscaler.pid

#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p evidencias
if [[ -f evidencias/autoscaler.pid ]] && kill -0 "$(cat evidencias/autoscaler.pid)" 2>/dev/null; then
  echo 'Autoscaler ja esta rodando.'
  exit 1
fi
# Exigir ociosidade ANTES de reduzir qualquer worker para 1.
TAREFAS=$(docker compose exec -T postgres-meta psql -U airflow -d airflow -Atc \
  "SELECT COUNT(*) FROM task_instance WHERE dag_id='calango_fakestore_distribuido' AND state IN ('scheduled','queued','running');")
if [[ "$TAREFAS" != "0" ]]; then
  echo "Ainda ha $TAREFAS tasks em execucao/fila. Termine as DAG Runs antes de iniciar o autoscaler."
  exit 1
fi
# Comecar fase automatica com 1 worker, depois adaptar automaticamente.
docker compose --profile dinamico up -d --no-deps --scale airflow-worker=1 airflow-worker
nohup python3 -u scripts/autoscaler.py --intervalo 5 --ociosidade 40 \
  >> evidencias/autoscaler.log 2>&1 < /dev/null &
echo "$!" > evidencias/autoscaler.pid
echo "Autoscaler iniciado, PID $(cat evidencias/autoscaler.pid)"
echo 'Acompanhe: tail -f evidencias/autoscaler.log'

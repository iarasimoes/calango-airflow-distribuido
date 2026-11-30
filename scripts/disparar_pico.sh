#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
for i in {1..5}; do
  echo "Disparando DAG Run $i/5"
  docker compose exec -T airflow-webserver airflow dags trigger calango_fakestore_distribuido
done
echo 'Cinco execucoes solicitadas. Acompanhe o Graph no Airflow e os workers no Flower.'

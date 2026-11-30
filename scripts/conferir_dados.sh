#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose exec -T postgres-analytics psql -U analytics -d analytics -c \
 "SELECT entidade, COUNT(*) AS runs, SUM(quantidade) AS registros_coletados FROM ingestao_fakestore GROUP BY entidade ORDER BY entidade;"

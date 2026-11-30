# Relatorio de evidencias - Atividade 02 - Airflow Distribuido

**Curso:** Orquestracao de Workflows  
**Projeto:** Calango Investimentos - FakeStore API  
**Ambiente:** Docker Compose / Apache Airflow 2.9.3 / CeleryExecutor / Redis / PostgreSQL / Flower

> Preencher com prints REAIS antes de exportar para PDF. Este arquivo nao e uma evidencia de testes ja executados.

## 1. Arquitetura e captura paralela

- DAG `calango_fakestore_distribuido` com as tasks `capturar_users`, `capturar_products`, `capturar_carts` em paralelo e `consolidar_resumo` ao final.
- XCom: somente entidade e quantidade; JSON completo armazenado em `postgres-analytics`.
- Timezone: `America/Sao_Paulo`; `catchup=False`.

**Print 01:** Graph do Airflow mostrando 3 tarefas paralelas bem-sucedidas. `docs/screenshots/01-graph.png`

## 2. Inicializacao com 3 workers fixos

Comando: `docker compose --profile fixo up -d --no-deps airflow-worker-1 airflow-worker-2 airflow-worker-3`

**Print 02:** Terminal com `docker compose ps` e 3 workers. `docs/screenshots/02-3workers.png`

**Print 03:** Flower mostrando 3 workers ativos. `docs/screenshots/03-flower-3.png`

## 3. Destruicao dos workers e escalonamento manual

Comandos: `docker compose --profile fixo stop airflow-worker-1 airflow-worker-2 airflow-worker-3` e `docker compose --profile fixo rm -f airflow-worker-1 airflow-worker-2 airflow-worker-3`.

**Print 04:** Terminal mostrando ausencia dos workers. `docs/screenshots/04-workers-removidos.png`

Depois: subir 5 e reduzir para 2 sem derrubar scheduler, webserver, Redis ou bancos.

**Print 05:** Flower com 5 workers. `docs/screenshots/05-flower-5.png`

**Print 06:** Flower com 2 workers apos reducao. `docs/screenshots/06-flower-2.png`

## 4. Escala automatica de 1 ate 5 workers

- **Sinal utilizado:** tasks da DAG em estados `scheduled`, `queued` e `running`, consultadas no PostgreSQL de metadados.
- **Aumento:** calcula `ceil((pendentes + executando)/2)` e limita a 5, com pelo menos 1 worker.
- **Reducao:** so depois de pelo menos 40s com zero tasks pendentes e zero executando.
- **Garantia adotada:** nao reduzir enquanto uma task estiver em execucao; adicionalmente SIGTERM com grace period de 3 minutos para Celery.
- **Alternativas:** workers fixos (custo ocioso), apenas `docker compose --scale` manual (nao automatico), Celery `--autoscale` (ajusta processos dentro de cada worker, nao quantidade de containers) e Kubernetes/HPA (fora do escopo).

**Print 07:** log com `AJUSTE: solicitando 5 worker(s)`. `docs/screenshots/07-auto-sobe.png`

**Print 08:** Flower com 5 workers no pico. `docs/screenshots/08-auto-pico-flower.png`

**Print 09:** log mostrando a reducao para 1 worker apos o pico. `docs/screenshots/09-auto-desce.png`

**Print 10:** Graph do Airflow com cinco DAG Runs bem-sucedidas, sem tasks vermelhas. `docs/screenshots/10-graph-5-runs.png`

## 5. Persistencia

A tabela `ingestao_fakestore` tem chave primaria `(dag_run_id, entidade)` e `ON CONFLICT DO UPDATE`.

**Print 11:** Consulta ao PostgreSQL exibindo as entidades e contagens. `docs/screenshots/11-postgresql.png`

## 6. Conclusao

Descrever somente o que foi de fato observado nas UIs e nos logs. Sem prints reais, esta entrega ainda nao cumpre a exigencia do professor.

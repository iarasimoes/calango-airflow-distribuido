# Atividade 02 - Airflow Distribuído | Calango Investimentos

Projeto acadêmico de **orquestração distribuída com Apache Airflow 2.9.3 e CeleryExecutor**, desenvolvido para demonstrar processamento paralelo, ajuste manual de capacidade e **autoescalonamento de 1 a 5 workers**, conforme a demanda.

A DAG consulta os endpoints **Users, Products e Carts** da [FakeStore API](https://fakestoreapi.com/docs), grava as respostas em PostgreSQL e consolida um resumo. O ambiente utiliza Docker Compose, Redis como broker e Flower para monitoramento.

**Execução validada em 29/11/2026:** uma execução inicial e cinco execuções adicionais para simular pico, totalizando **6 DAG Runs concluídas com sucesso, sem falhas**. Durante o teste, o escalonador passou de **1 para 5 workers** e retornou a **1 worker** após a ociosidade.

> **Entrega da atividade:** [Relatório em PDF com evidências reais de execução](docs/Relatorio_Atividade_02_Airflow_Distribuido_Calango.pdf) (9 páginas).

## Arquitetura

```text
                       Airflow Webserver :18085
                                |
                            Scheduler
                                |
                       Redis (broker Celery)
                                |
                     Celery Workers (1 a 5)
                         /      |      \
                        /       |       \
                     Users   Products   Carts
                        \       |       /
                         \      |      /
                   PostgreSQL analítico (JSONB)
                                |
                    XComs de metadados pequenos
                                |
                        consolidar_resumo

   PostgreSQL de metadados: DAG Runs e estados das tasks
   Flower :15556: monitoramento dos workers
```

### Decisões técnicas

- **Execução distribuída:** `CeleryExecutor`, Redis como broker e PostgreSQL para metadados e backend de resultados do Celery.
- **Workers fixos e dinâmicos:** perfil Compose `fixo` com três serviços distintos; perfil `dinamico` com um serviço replicável usando `--scale`.
- **Processamento paralelo:** três tasks independentes (`capturar_users`, `capturar_products` e `capturar_carts`), reunidas por `consolidar_resumo` (fan-out/fan-in).
- **Persistência:** banco PostgreSQL analítico separado, tabela `ingestao_fakestore`, coluna JSONB e chave única `(dag_run_id, entidade)`. A gravação utiliza `ON CONFLICT`, evitando duplicações na repetição da mesma task.
- **XComs pequenos:** cada captura retorna apenas entidade e quantidade; os dados completos são persistidos no banco.
- **Agendamento:** `schedule=None` para os testes manuais, `start_date` com `pendulum` em `America/Sao_Paulo` e `catchup=False`.
- **Simulação de carga:** 20 segundos de processamento por captura e `max_active_runs=10` para permitir várias execuções concorrentes.
- **Isolamento:** Compose com `name: puc-calango-distribuido`, sem nomes fixos de container; Redis e PostgreSQL não expõem portas ao host. As interfaces web ficam vinculadas a `127.0.0.1`.
- **Resiliência:** `restart: unless-stopped` nos serviços contínuos; `airflow-init` é um serviço de inicialização e termina com `Exited (0)`.

## Pré-requisitos

- Docker Engine e plugin Docker Compose (`docker compose`).
- Bash e Python 3 no host para o autoscaler.
- Acesso à internet para baixar imagens e consultar `fakestoreapi.com`.
- Memória suficiente para o Airflow, PostgreSQL, Redis e até cinco workers (recomendação para o laboratório: **6 GB livres**).

> O autoscaler roda **no host**, usando o Docker CLI. Ele não precisa montar `/var/run/docker.sock` em outro container. Os comandos afetam apenas os serviços deste projeto Compose.

## Como executar

### 1. Preparar o ambiente

```bash
cd calango-airflow-distribuido-atividade02
bash scripts/preparar.sh
docker compose config --quiet
```

O script prepara `.env`, diretórios e permissões para o UID do Airflow. **Não envie o arquivo `.env` ao GitHub.**

### 2. Iniciar os serviços e três workers fixos

```bash
docker compose up -d --build postgres-meta postgres-analytics redis airflow-init airflow-webserver airflow-scheduler flower
docker compose logs --tail=80 airflow-init
# O init deve terminar com Exited (0).
docker compose --profile fixo up -d --no-deps airflow-worker-1 airflow-worker-2 airflow-worker-3
docker compose --profile fixo ps -a
```

**URLs na máquina que executa Docker:**

| Interface | URL |
| --- | --- |
| Airflow | `http://localhost:18085` |
| Flower | `http://localhost:15556` |

Usuário inicial do Airflow: `admin`; senha definida em `AIRFLOW_ADMIN_PASSWORD` no `.env`.

**Acesso remoto opcional:** como as portas estão restritas a `127.0.0.1`, utilize um túnel SSH no computador de acesso. Neste exemplo, a porta local do Flower foi alterada para `25556` para evitar conflitos:

```bash
ssh -N -L 18085:127.0.0.1:18085 -L 25556:127.0.0.1:15556 usuario@servidor
```

Com o túnel ativo, abra `http://localhost:18085` (Airflow) e `http://localhost:25556` (Flower). Em execução local, use as URLs da tabela anterior, sem túnel.

### 3. Validar a DAG e os dados

```bash
docker compose exec -T airflow-scheduler airflow dags list
docker compose exec -T airflow-scheduler airflow dags list-import-errors
docker compose exec -T airflow-webserver airflow dags trigger calango_fakestore_distribuido
# Após a execução terminar:
bash scripts/conferir_dados.sh
```

Na execução inicial registrada, foram persistidos **10 usuários, 20 produtos e 7 carrinhos**. A quantidade pode variar conforme os dados retornados pela API.

### 4. Interromper e remover os workers fixos

Execute após concluir as tasks:

```bash
docker compose --profile fixo stop airflow-worker-1 airflow-worker-2 airflow-worker-3
docker compose --profile fixo rm -f airflow-worker-1 airflow-worker-2 airflow-worker-3
docker compose --profile fixo ps -a
```

Esses comandos preservam o scheduler, webserver, Redis, Flower e os bancos.

### 5. Escalonamento manual: cinco para dois workers

```bash
# Aumentar para cinco workers sem recriar os serviços principais:
docker compose --profile dinamico up -d --no-deps --scale airflow-worker=5 airflow-worker
docker compose --profile dinamico ps

# Quando não houver tasks em execução, reduzir para dois:
docker compose --profile dinamico up -d --no-deps --scale airflow-worker=2 airflow-worker
docker compose --profile dinamico ps
```

A redução manual foi realizada sem tarefas ativas. O Flower pode manter registros de workers antigos como **Offline**, mesmo após a remoção dos containers.

### 6. Autoescalonamento: um a cinco workers

O script `scripts/autoscaler.py`, executado no host, consulta os estados da DAG no banco de metadados do Airflow **a cada 5 segundos**:

- **Sinal de demanda:** tasks `queued`, `scheduled` e `running`.
- **Regra de expansão:** `ceil((fila + executando) / 2)`, limitada ao mínimo de 1 e máximo de 5 workers.
- **Regra de redução:** somente após **40 segundos de ociosidade**, sem tasks pendentes ou em execução, reduz para 1 worker.
- **Proteção do trabalho:** o script não reduz a quantidade de workers enquanto há tasks ativas. O desligamento também utiliza SIGTERM e período de graça configurado no Compose.

Essa é uma solução didática voltada para um único host. Entre as alternativas avaliadas estão manter cinco workers fixos, escalar manualmente, usar o autoscale interno do Celery (processos, não containers) e Kubernetes HPA (maior complexidade operacional).

> Não execute o autoscaler junto com comandos de escalonamento manual. Inicie esta fase somente depois de terminar os testes da etapa anterior.

```bash
bash scripts/iniciar_autoscaler.sh
tail -f evidencias/autoscaler.log
```

Em **outro terminal**, simule a demanda:

```bash
bash scripts/disparar_pico.sh
```

O script solicita **cinco DAG Runs em sequência rápida**. Acompanhe no Flower e no Airflow. Para encerrar o autoscaler:

```bash
bash scripts/parar_autoscaler.sh
```

### 7. Consultar os resultados no PostgreSQL

```bash
bash scripts/conferir_dados.sh

docker compose exec -T postgres-analytics psql -U analytics -d analytics -c \
  'SELECT dag_run_id, entidade, quantidade, coletado_em FROM ingestao_fakestore ORDER BY coletado_em DESC LIMIT 15;'
```

## Resultados obtidos

| Verificação | Resultado observado |
| --- | --- |
| Configuração fixa | 3 workers online no Flower |
| Remoção | 3 workers fixos parados e removidos, serviços base preservados |
| Escalonamento manual | 5 workers online, depois 2 |
| Autoescalonamento antes do pico | 1 worker, sem fila |
| Autoescalonamento no pico | Expansão progressiva de 1 → 2 → 3 → 5 workers |
| Demanda máxima observada | 13 tasks na fila e até 5 em execução |
| Autoescalonamento após o pico | Redução de 5 → 1 após 40 segundos sem demanda |
| DAG Runs | 6 concluídas com sucesso (1 validação + 5 de pico) |
| Falhas de tasks registradas nas 6 execuções | 0 |

Esses resultados foram registrados no ambiente de testes em **29 de novembro de 2026**. Demonstram o funcionamento da estratégia nesta simulação, não uma garantia de disponibilidade ou escalabilidade em produção.

## Evidências de execução

**Relatório completo para entrega:** [Abrir PDF com as capturas e análise de cada etapa](docs/Relatorio_Atividade_02_Airflow_Distribuido_Calango.pdf).

### Pipeline paralelo e workers fixos

![Graph View da DAG com as três capturas paralelas](docs/screenshots/02-airflow-graph.png)

![Flower com três workers fixos online](docs/screenshots/01-flower-3-workers.png)

### Remoção e escala manual

![Containers após a remoção dos três workers fixos](docs/screenshots/04-workers-fixos-removidos.png)

![Flower com cinco workers online](docs/screenshots/05-flower-5-workers.png)

![Flower após redução para dois workers online](docs/screenshots/06-flower-2-workers.png)

### Autoescalonamento e teste de pico

![Log de crescimento e redução automática dos workers](docs/screenshots/07-autoscaler-escalonamento.png)

![Flower durante o pico com cinco workers ativos](docs/screenshots/08-flower-pico.png)

![Resumo do Airflow com as seis execuções bem-sucedidas](docs/screenshots/08-airflow-execucoes-sucesso.png)

**Evidências adicionais:** [persistência no PostgreSQL](docs/screenshots/03-postgresql-capturas.png) · [um worker em repouso](docs/screenshots/07-autoscaler-1-worker.png) · [log durante o pico](docs/screenshots/07-autoscaler-pico.png).

## Encerramento e cuidados

```bash
# Parar o autoscaler antes de encerrar os serviços:
bash scripts/parar_autoscaler.sh

# Conferir containers e recursos:
docker compose --profile dinamico ps -a
free -h

# Encerrar os serviços preservando os volumes:
docker compose --profile dinamico down
```

**Não utilize `docker compose down -v`** se deseja preservar os dados. Evite também `docker system prune` e outros comandos globais quando houver projetos compartilhando o mesmo Docker Engine.

## Referências

- [Apache Airflow 2.9.3 — Docker Compose](https://airflow.apache.org/docs/apache-airflow/2.9.3/howto/docker-compose/)
- [Docker Compose — escala de serviços](https://docs.docker.com/reference/cli/docker/compose/up)
- [Celery — operação e desligamento de workers](https://docs.celeryq.dev/en/stable/userguide/workers.html)
- [FakeStore API](https://fakestoreapi.com/docs)

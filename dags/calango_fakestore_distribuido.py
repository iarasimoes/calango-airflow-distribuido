"""Atividade 02: tres capturas independentes em CeleryExecutor.

Cada task persiste o JSON no PostgreSQL e retorna somente metadados pequenos
pelo XCom. O sleep de 20 segundos permite observar o pico no Flower.
"""
from __future__ import annotations

import json
import time
from datetime import timedelta

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

API = "https://fakestoreapi.com"


def coletar_e_persistir(entidade: str) -> dict:
    resposta = requests.get(f"{API}/{entidade}", timeout=25)
    resposta.raise_for_status()
    dados = resposta.json()
    if not isinstance(dados, list):
        raise ValueError(f"Resposta inesperada para {entidade}: nao e lista")

    # Simulacao exigida no enunciado para evidenciar fila e escalonamento.
    time.sleep(20)

    contexto = get_current_context()
    run_id = contexto["run_id"]
    hook = PostgresHook(postgres_conn_id="calango_analytics")
    hook.run(
        """
        INSERT INTO ingestao_fakestore (dag_run_id, entidade, quantidade, dados)
        VALUES (%s, %s, %s, %s::jsonb)
        ON CONFLICT (dag_run_id, entidade)
        DO UPDATE SET quantidade = EXCLUDED.quantidade,
                      dados = EXCLUDED.dados,
                      coletado_em = NOW()
        """,
        parameters=(run_id, entidade, len(dados), json.dumps(dados)),
    )
    # Apenas dados pequenos no XCom (nao o JSON de usuarios/produtos/carrinhos).
    return {"entidade": entidade, "quantidade": len(dados)}


@dag(
    dag_id="calango_fakestore_distribuido",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=10,
    tags=["calango", "atividade-02", "celery"],
)
def pipeline_calango():
    @task(retries=2, retry_delay=timedelta(seconds=10), retry_exponential_backoff=True)
    def capturar_users():
        return coletar_e_persistir("users")

    @task(retries=2, retry_delay=timedelta(seconds=10), retry_exponential_backoff=True)
    def capturar_products():
        return coletar_e_persistir("products")

    @task(retries=2, retry_delay=timedelta(seconds=10), retry_exponential_backoff=True)
    def capturar_carts():
        return coletar_e_persistir("carts")

    @task
    def consolidar_resumo(resultados: list[dict]):
        resumo = {item["entidade"]: item["quantidade"] for item in resultados}
        print("Resumo da execucao:", resumo)
        return resumo

    # Tres ramos independentes (fan-out) e reuniao no consolidar (fan-in).
    consolidar_resumo([capturar_users(), capturar_products(), capturar_carts()])


pipeline_calango()

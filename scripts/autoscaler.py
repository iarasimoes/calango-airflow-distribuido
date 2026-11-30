#!/usr/bin/env python3
"""Autoescalonamento didatico via Docker Compose, executado NO HOST.

Evita montar /var/run/docker.sock em containers (risco na VPS). Mede a demanda
na metadata DB do Airflow; aumenta entre 1 e 5 workers quando ha fila e reduz
somente apos um periodo sem tasks agendadas, em fila ou em execucao.
"""
from __future__ import annotations

import argparse
import math
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
DAG_ID = "calango_fakestore_distribuido"
RUNNING = True


def log(msg: str) -> None:
    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{timestamp}] {msg}", flush=True)


def cmd(args: list[str], check: bool = True) -> str:
    p = subprocess.run(args, cwd=BASE, text=True, capture_output=True)
    if check and p.returncode != 0:
        raise RuntimeError(f"comando falhou: {' '.join(args)}\n{p.stderr.strip()}")
    return p.stdout.strip()


def compose(*args: str) -> str:
    return cmd(["docker", "compose", "--profile", "dinamico",
                "-f", str(BASE / "docker-compose.yml"), *args])


def metricas() -> tuple[int, int]:
    sql = (
        "SELECT "
        "COUNT(*) FILTER (WHERE state IN ('queued','scheduled')), "
        "COUNT(*) FILTER (WHERE state='running') "
        "FROM task_instance WHERE dag_id='" + DAG_ID + "';"
    )
    saida = compose("exec", "-T", "postgres-meta", "psql", "-U", "airflow",
                    "-d", "airflow", "-At", "-F", ",", "-c", sql)
    ultima = saida.splitlines()[-1]
    fila, executando = ultima.split(",", 1)
    return int(fila), int(executando)


def workers_ativos() -> int:
    saida = compose("ps", "--status", "running", "-q", "airflow-worker")
    return sum(bool(x.strip()) for x in saida.splitlines())


def ajustar(replicas: int) -> None:
    log(f"AJUSTE: solicitando {replicas} worker(s)")
    compose("up", "-d", "--no-deps", "--scale", f"airflow-worker={replicas}",
            "airflow-worker")
    log(f"AJUSTE CONCLUIDO: {workers_ativos()} worker(s) rodando")


def handle_stop(_sig: int, _frame: object) -> None:
    global RUNNING
    RUNNING = False


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--intervalo", type=int, default=5, help="Segundos entre verificacoes")
    parser.add_argument("--ociosidade", type=int, default=40,
                        help="Segundos sem tarefas para voltar a 1 worker")
    args = parser.parse_args()
    if args.intervalo < 2 or args.ociosidade < 10:
        parser.error("Use intervalo >= 2 e ociosidade >= 10")
    signal.signal(signal.SIGTERM, handle_stop)
    signal.signal(signal.SIGINT, handle_stop)
    log("Iniciando autoscaler: minimo=1, maximo=5, concorrencia por worker=1")
    ultimo_uso = time.monotonic()
    while RUNNING:
        try:
            fila, executando = metricas()
            atuais = workers_ativos()
            demanda = fila + executando
            desejados = max(1, min(5, math.ceil(demanda / 2)))
            if demanda:
                ultimo_uso = time.monotonic()
            log(f"fila={fila} executando={executando} workers={atuais} alvo={desejados}")
            if atuais < desejados:
                ajustar(desejados)
            elif atuais > 1 and demanda == 0:
                idle = time.monotonic() - ultimo_uso
                if idle >= args.ociosidade:
                    # NENHUMA task rodando: nao ha trabalho a interromper.
                    ajustar(1)
                else:
                    log(f"Aguardando ociosidade ({idle:.0f}/{args.ociosidade}s) para reduzir")
            elif atuais == 0:
                ajustar(1)
        except (RuntimeError, ValueError, IndexError) as exc:
            log(f"ERRO (sem efetuar escala): {exc}")
        for _ in range(args.intervalo):
            if not RUNNING:
                break
            time.sleep(1)
    log("Autoscaler encerrado. Containers preservados.")


if __name__ == "__main__":
    main()

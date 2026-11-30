-- Banco analitico separado do banco de metadados do Airflow.
CREATE TABLE IF NOT EXISTS ingestao_fakestore (
    dag_run_id TEXT NOT NULL,
    entidade TEXT NOT NULL CHECK (entidade IN ('users', 'products', 'carts')),
    quantidade INTEGER NOT NULL CHECK (quantidade >= 0),
    dados JSONB NOT NULL,
    coletado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (dag_run_id, entidade)
);

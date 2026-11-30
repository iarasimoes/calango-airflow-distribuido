FROM apache/airflow:2.9.3-python3.11

# Mantem o Airflow da aula (2.9.3) e garante a disponibilidade do PostgresHook.
USER airflow
RUN pip install --no-cache-dir \
    "apache-airflow==2.9.3" \
    "apache-airflow-providers-postgres==5.11.2" \
    "requests==2.31.0" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.11.txt"

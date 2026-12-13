FROM apache/airflow:3.4.1-python3.11

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==3.4.1" -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.11.txt"

# dbt fora das constraints do Airflow; dbt-postgres sozinho puxaria um dbt-core pre-release.
USER root
RUN python -m venv /opt/dbt-venv && /opt/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.12.8 dbt-postgres==1.11.0
USER airflow

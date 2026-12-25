FROM apache/airflow:slim-3.4.1-python3.12

ARG CONSTRAINTS=https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt
RUN pip install --no-cache-dir --constraint "$CONSTRAINTS" \
    apache-airflow==3.4.1 apache-airflow-providers-postgres "psycopg[binary]" pyarrow structlog

COPY --chown=airflow:0 pipelines /opt/lab/pipelines
COPY --chown=airflow:0 reliability /opt/lab/reliability
COPY --chown=airflow:0 --chmod=0755 docker/airflow-start.sh /opt/lab/airflow-start.sh
ENV PYTHONPATH=/opt/lab AIRFLOW__CORE__DAGS_FOLDER=/opt/lab/pipelines

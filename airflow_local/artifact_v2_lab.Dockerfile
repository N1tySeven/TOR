FROM egp-airflow-portable-worker:3.4.1

USER root
RUN python -m pip install --no-cache-dir "minio==7.2.20"
RUN mkdir -p /home/airflow/artifact-v2-e2e && chown -R airflow:0 /home/airflow/artifact-v2-e2e
USER airflow

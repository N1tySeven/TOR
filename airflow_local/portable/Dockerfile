FROM apache/airflow:3.4.1
USER airflow
ENV PLAYWRIGHT_BROWSERS_PATH=/home/airflow/egp-browsers
RUN uv venv /home/airflow/pipeline-venv && \
    uv pip install --python /home/airflow/pipeline-venv/bin/python \
    'requests>=2.31,<3' 'cryptography>=42' 'PyYAML>=6,<7' \
    'minio>=7.2,<8' 'playwright==1.62.0' 'python-dotenv>=1,<2' \
    'defusedxml>=0.7,<1' 'filelock>=3.13,<4'
USER root
RUN /home/airflow/pipeline-venv/bin/python -m playwright install-deps chromium && apt-get clean
USER airflow
RUN /home/airflow/pipeline-venv/bin/python -m playwright install chromium

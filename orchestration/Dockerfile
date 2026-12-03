FROM apache/airflow:2.11.0-python3.12
USER root
RUN install -d -o airflow -g root /opt/p7 /opt/p7-env /workspace/p7
USER airflow
WORKDIR /opt/p7
COPY warehouse/requirements.txt /tmp/p7-warehouse.txt
RUN python -m venv /opt/p7-env && /opt/p7-env/bin/pip install --no-cache-dir -r /tmp/p7-warehouse.txt boto3==1.44.18 databricks-sdk==0.171.0
COPY --chown=airflow:root contracts/ contracts/
COPY --chown=airflow:root warehouse/ warehouse/
COPY --chown=airflow:root cloud/ cloud/
COPY --chown=airflow:root orchestration/ orchestration/
COPY --chown=airflow:root orchestration/dags/ /opt/airflow/dags/
ENV P7_DATA_ROOT=/workspace/p7 AIRFLOW__CORE__LOAD_EXAMPLES=false DBT_SEND_ANONYMOUS_USAGE_STATS=false
WORKDIR /opt/airflow

FROM eclipse-temurin:17.0.15_6-jre-jammy AS jre
FROM apache/airflow:2.10.5-python3.11
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PYTHONPATH=/app PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements.txt pyspark==3.5.5 delta-spark==3.3.2 && pip check
COPY docker/jars.py /tmp/
RUN python /tmp/jars.py

RUN pip install --no-cache-dir fastavro==1.10.0 openlineage-python==1.27.0 prometheus-client==0.21.1 boto3==1.36.3 && pip check
RUN python -m venv /home/airflow/dbt && /home/airflow/dbt/bin/pip install --no-cache-dir dbt-core==1.9.8 dbt-postgres==1.9.0 && /home/airflow/dbt/bin/pip check
ENV DBT_SEND_ANONYMOUS_USAGE_STATS=false DBT_LOG_PATH=/tmp/dbt-logs DBT_TARGET_PATH=/tmp/dbt-target

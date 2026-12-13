FROM fleet-ui:1.45.1 AS dashboard
COPY .streamlit /app/.streamlit
COPY dashboard /app/dashboard
COPY src/__init__.py /app/src/__init__.py
COPY src/warehouse /app/src/warehouse
ENV HOME=/tmp
USER 10001

FROM python:3.11.11-slim-bookworm AS dbt
RUN pip install --no-cache-dir dbt-core==1.9.8 dbt-postgres==1.9.0
WORKDIR /analytics
COPY analytics /analytics
ENV HOME=/tmp DBT_SEND_ANONYMOUS_USAGE_STATS=false DBT_LOG_PATH=/tmp/logs DBT_TARGET_PATH=/tmp/target
USER 10001
CMD ["dbt","test","--profiles-dir","/analytics"]

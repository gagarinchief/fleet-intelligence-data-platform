FROM eclipse-temurin:17.0.15_6-jre-jammy AS jre
FROM apache/airflow:2.10.5-python3.11
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PYTHONPATH=/app PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements.txt pyspark==3.5.5 delta-spark==3.3.2 && pip check
COPY docker/jars.py /tmp/
RUN python /tmp/jars.py

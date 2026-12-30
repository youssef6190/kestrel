# Kestrel M3: one image for Airflow (which runs the M1 + M2 pipeline as tasks), the Streamlit
# dashboard and the warehouse MCP server. Build context = repository root (compose: context ..)
# because the tasks import M1/kestrel_m1 and M2/kestrel_m2 and read the raw pack in M1/data/raw.
FROM apache/airflow:3.4.0-python3.13

USER root
# Java for Spark (the M2 analyses run in local mode inside the task process)
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless curl procps \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /opt/jars \
 && curl -sSfL -o /opt/jars/postgresql-42.7.4.jar \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar
USER airflow

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    KESTREL_SPARK_JDBC_JAR=/opt/jars/postgresql-42.7.4.jar \
    PYTHONPATH=/app/M1:/app/M2:/app/M3

# apache-airflow is pinned in the same install, so pip resolves our pins around it
COPY M2/requirements.txt M2/requirements-dev.txt /tmp/m2/
COPY M3/requirements.txt /tmp/m3/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==3.4.0" -r /tmp/m2/requirements-dev.txt -r /tmp/m3/requirements.txt

# M1 + M2 code and the raw pack (read-only inputs of the pipeline). M3 itself is bind-mounted
# by compose (./ -> /app/M3), and copied here too so the image also works on its own.
COPY --chown=airflow:root M1/kestrel_m1 /app/M1/kestrel_m1
COPY --chown=airflow:root M1/data/raw /app/M1/data/raw
COPY --chown=airflow:root M1/output/metrics /app/M1/output/metrics
COPY --chown=airflow:root M2/kestrel_m2 /app/M2/kestrel_m2
COPY --chown=airflow:root M2/pytest.ini /app/M2/pytest.ini
COPY --chown=airflow:root M3 /app/M3

WORKDIR /app/M3

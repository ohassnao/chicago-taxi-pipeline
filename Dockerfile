FROM apache/airflow:2.10.4-python3.11

USER root
# Java pour Spark (default-jre-headless = OpenJDK 17 sur Debian bookworm, amd64 et arm64)
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && apt-get clean && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/spark-ivy && chown -R airflow:0 /opt/spark-ivy && chmod -R g+rwX /opt/spark-ivy
ENV JAVA_HOME=/usr/lib/jvm/default-java \
    SPARK_IVY_DIR=/opt/spark-ivy \
    PYTHONPATH=/opt/airflow/src \
    RUN_SPARK_INTEGRATION=1

USER airflow
COPY requirements.txt requirements-dev.txt /tmp/
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
    -r /tmp/requirements.txt -r /tmp/requirements-dev.txt
COPY pyproject.toml /opt/airflow/pyproject.toml

# Pré-téléchargement des jars Delta + hadoop-aws au build (runs plus rapides, pas de dépendance réseau à Maven)
COPY src /opt/airflow/src
RUN python -m taxi_pipeline.spark_session --warmup && chmod -R g+rwX /opt/spark-ivy

# ================================================================
# SMART RETAIL ANALYTICS — Dockerfile Airflow (Léger)
# ================================================================
# Image basée sur Apache Airflow 2.8.0
# RÔLE : Orchestrer le pipeline — NE PAS exécuter Spark directement
# ================================================================

FROM apache/airflow:2.8.0-python3.11

LABEL maintainer="Smart Retail Analytics"
LABEL description="Airflow avec providers Spark et Kafka"

# ---------------------------------------------------------------
# INSTALLATION JAVA (nécessaire pour spark-submit)
# ---------------------------------------------------------------
USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jdk-headless \
    curl \
    netcat-openbsd \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH=$JAVA_HOME/bin:$PATH

# ---------------------------------------------------------------
# PROVIDERS AIRFLOW UNIQUEMENT (légers, pas de pyspark ici)
# Airflow soumet les jobs Spark via SparkSubmitOperator,
# il ne les EXÉCUTE pas lui-même.
# ---------------------------------------------------------------
USER airflow

RUN pip install --no-cache-dir \
    apache-airflow-providers-apache-spark==4.1.5 \
    apache-airflow-providers-http==4.7.0 \
    kafka-python==2.0.2 \
    minio==7.2.5 \
    boto3==1.34.0 \
    python-dotenv==1.0.0 \
    loguru==0.7.2

EXPOSE 8080

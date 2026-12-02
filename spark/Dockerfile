FROM apache/spark:latest

USER root

ENV SPARK_HOME=/opt/spark
ENV PATH=$SPARK_HOME/bin:$PATH
ENV SPARK_USER=root
ENV HADOOP_USER_NAME=root
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

WORKDIR /app

RUN apt-get update && \
    apt-get install -y curl python3 python3-pip && \
    rm -rf /var/lib/apt/lists/*

RUN python3 -m pip install --no-cache-dir \
    kafka-python \
    pandas \
    boto3 \
    pyarrow \
    s3fs \
    minio \
    loguru \
    tqdm \
    python-dotenv

CMD ["/bin/bash", "-c", "if [ \"$SPARK_MODE\" = \"master\" ]; then /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master --host ${SPARK_MASTER_HOST:-spark-master} --port ${SPARK_MASTER_PORT:-7077} --webui-port ${SPARK_MASTER_WEBUI_PORT:-8080}; else /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker ${SPARK_MASTER_URL:-spark://spark-master:7077} --webui-port ${SPARK_WORKER_WEBUI_PORT:-8081}; fi"]
FROM eclipse-temurin:17-jdk-jammy AS java
FROM apache/airflow:3.1.8-python3.12

USER root
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="/opt/java/openjdk/bin:${PATH}"
RUN mkdir -p /opt/etl/tmp/s3a /opt/etl/tmp/hadoop /opt/etl/src /opt/etl/configs /opt/etl/jars \
    && chown -R airflow:0 /opt/etl && chmod -R g+rwX /opt/etl

USER airflow
COPY --chown=airflow:0 requirements.txt /opt/etl/requirements.txt
ENV ETL_HOME=/opt/etl ETL_PYTHON=/opt/etl/venv/bin/python
ENV PYSPARK_PYTHON=/opt/etl/venv/bin/python PYSPARK_DRIVER_PYTHON=/opt/etl/venv/bin/python
RUN python -m venv /opt/etl/venv \
    && "$ETL_PYTHON" -m pip install --no-cache-dir -r /opt/etl/requirements.txt \
    && "$ETL_PYTHON" -m pip check \
    && java -version \
    && "$ETL_PYTHON" -c "import pyspark, py4j, boto3, botocore, yaml, pandas, pytest; print('ETL dependency validation passed')"
WORKDIR /opt/airflow

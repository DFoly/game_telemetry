FROM apache/airflow:3.4.1-python3.12

USER root
RUN mkdir -p /ivy && chown airflow /ivy

COPY --from=lakehouse-spark:4.1.4 /opt/java/openjdk /opt/java
COPY --from=lakehouse-spark:4.1.4 /opt/spark /opt/spark

ENV JAVA_HOME=/opt/java \
    SPARK_HOME=/opt/spark \
    PATH="/opt/java/bin:/opt/spark/bin:${PATH}"

USER airflow
RUN pip install --no-cache-dir apache-airflow-providers-apache-spark
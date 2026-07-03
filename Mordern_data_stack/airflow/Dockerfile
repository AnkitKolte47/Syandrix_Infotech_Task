FROM apache/airflow:2.9.3

USER root

# Install OpenJDK 17 and procps (required by Spark execution scripts)
RUN apt-get update && \
    apt-get install -y openjdk-17-jdk-headless procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set the Java Home path variables inside the container
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow

# Pre-install your python dependencies
RUN pip install pyspark==3.5.1 kafka-python dbt-core dbt-postgres
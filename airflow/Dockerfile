
FROM apache/airflow:2.10.5-python3.11

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless curl && \
    ln -s "$(dirname "$(dirname "$(readlink -f /usr/bin/java)")")" /opt/java && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/opt/java
ENV SPARK_LOCAL_IP=127.0.0.1
ENV PYTHONPATH=/opt/traffic

USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow==2.10.5" \
    "pyspark==3.5.5"

COPY --chown=airflow:root jars.txt /tmp/jars.txt

RUN cd "$(python -c 'import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" && \
    while read -r artifact; do \
        curl -fsSLO --retry 4 "https://repo.maven.apache.org/maven2/$artifact" || exit 1; \
    done < /tmp/jars.txt

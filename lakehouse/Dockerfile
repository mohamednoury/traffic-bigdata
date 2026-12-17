FROM python:3.11-slim-bookworm
WORKDIR /app
ENV JAVA_HOME=/opt/java PYTHONUNBUFFERED=1 SPARK_LOCAL_IP=127.0.0.1 TZ=UTC
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
    && ln -s "$(dirname "$(dirname "$(readlink -f /usr/bin/java)")")" /opt/java \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir numpy==1.26.4 pyspark==3.5.5 confluent-kafka==2.6.1 minio==7.2.15
# Télécharger les connecteurs à la construction pour démarrer ensuite hors ligne.
COPY lakehouse/jars.txt /tmp/jars.txt
RUN cd /usr/local/lib/python3.11/site-packages/pyspark/jars && \
    while read -r artifact; do \
      curl -fsSLO --retry 4 "https://repo.maven.apache.org/maven2/$artifact" || exit 1; \
    done < /tmp/jars.txt
COPY config.json sources_to_kafka.py kafka_producer.py data_generator.py ./
COPY data/replay_trafic.csv data/ml_history.csv data/
COPY lakehouse/ lakehouse/
CMD ["python", "-m", "lakehouse.pipeline"]

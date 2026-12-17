FROM apache/spark:3.5.3-python3

USER root

WORKDIR /app

COPY services/spark_processor/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Pre-install Spark 3.5.3 Kafka Structured Streaming connector JARs
RUN curl -fSL https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar -o /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.3.jar && \
    curl -fSL https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar -o /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.3.jar && \
    curl -fSL https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar -o /opt/spark/jars/kafka-clients-3.4.1.jar && \
    curl -fSL https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar -o /opt/spark/jars/commons-pool2-2.11.1.jar

COPY config /app/config
COPY services/spark_processor/streaming_job.py /app/services/spark_processor/streaming_job.py

RUN mkdir -p /tmp/spark-checkpoints && chown -R spark:spark /app /tmp/spark-checkpoints

USER spark

ENV PYTHONUNBUFFERED=1

CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "/app/services/spark_processor/streaming_job.py"]

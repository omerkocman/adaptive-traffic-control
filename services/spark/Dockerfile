FROM apache/spark:3.5.3-python3

USER root
WORKDIR /app

ENV PYTHONUNBUFFERED=1
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

# Pre-download Spark Kafka connector JARs into /opt/spark/jars at build time
RUN mkdir -p /opt/spark/ivy && \
    echo "print('[OK] Spark Kafka JARs downloaded')" > /tmp/warmup.py && \
    /opt/spark/bin/spark-submit \
        --master local[1] \
        --conf spark.jars.ivy=/opt/spark/ivy \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
        /tmp/warmup.py && \
    for f in /opt/spark/ivy/jars/*.jar; do \
        [ -e "/opt/spark/jars/$(basename "$f")" ] || cp "$f" /opt/spark/jars/; \
    done && \
    rm -rf /opt/spark/ivy /tmp/warmup.py

CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "services/spark/spark_processor.py"]
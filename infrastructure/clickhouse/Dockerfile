FROM python:3.11-slim

WORKDIR /app

COPY infrastructure/clickhouse/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY config /app/config
COPY infrastructure/clickhouse/sink.py /app/infrastructure/clickhouse/sink.py

ENV PYTHONUNBUFFERED=1

CMD ["python", "/app/infrastructure/clickhouse/sink.py"]

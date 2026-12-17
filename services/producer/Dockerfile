FROM python:3.11-slim

WORKDIR /app

COPY services/producer/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY config /app/config
COPY services/producer/producer.py /app/services/producer/producer.py

ENV PYTHONUNBUFFERED=1

CMD ["python", "/app/services/producer/producer.py"]

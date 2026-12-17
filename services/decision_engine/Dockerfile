FROM python:3.11-slim

WORKDIR /app

COPY services/decision_engine/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY config /app/config
COPY services/decision_engine /app/services/decision_engine

ENV PYTHONUNBUFFERED=1

CMD ["python", "/app/services/decision_engine/controller.py"]

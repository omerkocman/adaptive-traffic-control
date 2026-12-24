FROM python:3.11-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1

RUN pip install --no-cache-dir kafka-python==3.0.13

CMD ["python", "services/decision/decision_service.py"]
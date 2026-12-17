FROM python:3.11-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        libx11-6 \
        libxext6 \
        libxrender1 \
        libgl1 \
        libexpat1 \
        libatomic1 && \
    rm -rf /var/lib/apt/lists/* && \
    pip install --no-cache-dir eclipse-sumo

ENV SUMO_HOME=/usr/local/lib/python3.11/site-packages/sumo

WORKDIR /app

COPY sumo/network /app/sumo/network
COPY sumo/scenarios /app/sumo/scenarios
COPY sumo/entrypoint.sh /app/sumo/entrypoint.sh

RUN sed -i 's/\r$//' /app/sumo/entrypoint.sh && \
    chmod +x /app/sumo/entrypoint.sh

EXPOSE 8813

ENTRYPOINT ["/app/sumo/entrypoint.sh"]

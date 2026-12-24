FROM python:3.11-slim

WORKDIR /app

# Print Python logs immediately without buffering
ENV PYTHONUNBUFFERED=1

# Minimal runtime libraries required by the eclipse-sumo Linux binary
RUN apt-get update && apt-get install -y --no-install-recommends \
    libatomic1 \
    libx11-6 \
    libxext6 \
    libxrender1 \
    libxft2 \
    libxcursor1 \
    libxrandr2 \
    libxi6 \
    libgl1 \
    libglu1-mesa \
    libfontconfig1 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

CMD ["python", "services/simulator/sim_runner.py"]
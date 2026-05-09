FROM python:3.11-slim

# Java is needed if you switch to the Beam KafkaIO (external transform).
# The default `--dev-mode` path uses kafka-python and does not need it.
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY *.py ./
ENV PYTHONUNBUFFERED=1

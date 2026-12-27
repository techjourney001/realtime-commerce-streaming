FROM python:3.11-slim-bookworm

# Java 17 for Spark; procps provides 'ps', which Spark's launch scripts use
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java \
    PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src ./src
COPY contracts ./contracts
# Download the Delta Lake and Kafka connector jars once, at build time
RUN python -m commerce_streaming.spark_session

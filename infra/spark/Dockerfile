FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
COPY wheels /wheels
RUN pip install --no-cache-dir --no-index --find-links /wheels pyspark==4.1.0
RUN pip install --no-cache-dir --no-index --find-links /wheels cassandra-driver
RUN pip install --no-cache-dir --no-index --find-links /wheels numpy
RUN chmod -R +x /usr/local/lib/python3.12/site-packages/pyspark/bin /usr/local/lib/python3.12/site-packages/pyspark/sbin
WORKDIR /app
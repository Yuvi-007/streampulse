FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu

USER root
RUN pip install --no-cache-dir redis==5.2.1 confluent-kafka==2.6.1
RUN mkdir -p /home/spark/.ivy2 /data/checkpoints /app \
    && chown -R spark:spark /home/spark /data/checkpoints /app

# pyspark ships inside SPARK_HOME, not site-packages: expose it so `python3 main.py` works.
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/app \
    PYTHONUNBUFFERED=1 \
    TZ=UTC \
    HOME=/home/spark

USER spark
WORKDIR /app

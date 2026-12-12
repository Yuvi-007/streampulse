FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu
USER root
RUN pip install --no-cache-dir redis confluent-kafka
RUN mkdir -p /home/spark/.ivy2 /data/checkpoints && chown -R spark:spark /home/spark/.ivy2 /data/checkpoints
USER spark
WORKDIR /app

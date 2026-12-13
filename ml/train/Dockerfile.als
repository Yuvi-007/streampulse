# One-shot ALS trainer image: Spark 3.5.7 (pinned) + numpy (needed by pyspark.ml) + redis.
# Build (context = ml/):  docker build -f ml/train/Dockerfile.als -t streampulse-ml-als ml
# Run:  docker run --rm --network streampulse_streampulse-net --env-file .env -v <repo>/data:/data streampulse-ml-als
FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu

USER root
RUN pip install --no-cache-dir numpy==1.26.4 redis==5.2.1
COPY . /app/ml
RUN chown -R spark:spark /app/ml

ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/app/ml \
    PYTHONUNBUFFERED=1 \
    TZ=UTC \
    HOME=/home/spark

USER spark
WORKDIR /app/ml
CMD ["python3", "train/train_als.py"]

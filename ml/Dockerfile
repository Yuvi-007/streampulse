FROM python:3.11-slim
# libgomp1: OpenMP runtime required by LightGBM.
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
ENV PYTHONUNBUFFERED=1 TZ=UTC
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
# Single worker on purpose: the churn scorer keeps per-session rolling state in process memory.
CMD ["sh", "-c", "exec uvicorn scorer.app:app --host 0.0.0.0 --port ${ML_SCORER_PORT:-8002} --workers 1"]

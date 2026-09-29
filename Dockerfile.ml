# Linux supplies libgomp for the official XGBoost wheel; this avoids host libomp drift.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    PIP_NO_CACHE_DIR=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
# The official CPU-only distribution avoids the full wheel's unnecessary NVIDIA runtime.
RUN pip install --upgrade pip \
    && pip install . "xgboost-cpu>=2.1,<4.0"

COPY migrations ./migrations
CMD ["python", "-m", "metrobike_intelligence.ml.xgboost_forecasting", "train"]

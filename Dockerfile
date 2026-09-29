# Multi-platform official images run natively on Intel Macs and Apple Silicon.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    PIP_NO_CACHE_DIR=1

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --upgrade pip && pip install .

COPY . .
EXPOSE 8000
CMD ["uvicorn", "metrobike_intelligence.api.main:app", "--host", "0.0.0.0", "--port", "8000"]

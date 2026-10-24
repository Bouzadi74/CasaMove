FROM python:3.12.12-slim-bookworm

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
COPY config ./config

RUN python -m pip install --no-cache-dir ".[kafka]"

ENTRYPOINT ["python", "-m", "casamove.ingestion.producer"]


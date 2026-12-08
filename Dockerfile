FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    ORCHARD_HOST=0.0.0.0 \
    ORCHARD_PORT=8000 \
    ORCHARD_DB_PATH=/tmp/orchard_mist_feats.sqlite

WORKDIR /app

COPY pyproject.toml requirements.txt README.md ./
COPY configs/ ./configs/
COPY docs/ ./docs/
COPY sample_data/ ./sample_data/
COPY src/ ./src/
COPY tests/ ./tests/

EXPOSE 8000

CMD ["python3", "-m", "orchard_mist_feats.server"]

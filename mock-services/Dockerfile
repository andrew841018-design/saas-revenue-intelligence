# Mock upstream services (SPEC §5). One image, four containers; env SERVICE picks the endpoints.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && useradd --system --uid 10001 --no-create-home app

COPY mock_services ./mock_services

USER app
EXPOSE 8000
# Single uvicorn worker on 0.0.0.0:8000 (see mock_services/__main__.py).
CMD ["python", "-m", "mock_services"]

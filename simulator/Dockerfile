# Synthetic upstream data generator (SPEC §6). Build context: simulator/.
# plans.csv comes from dbt/seeds via a read-only mount (SIM_PLANS_CSV), one price source.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && useradd --system --uid 10001 --no-create-home app

COPY simulator ./simulator

USER app
# No command: init, history if the tables are empty, then live (see simulator/__main__.py).
CMD ["python", "-m", "simulator"]

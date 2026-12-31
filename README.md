# SaaS Revenue Intelligence Platform

A data engineering project for a fictional B2B SaaS company. Synthetic upstream systems feed an Airflow + dbt pipeline into a PostgreSQL warehouse, and a FastAPI backend serves the Revenue Intelligence Console (Next.js).

All data is synthetic. Everything runs locally with Docker Compose, offline, using free and open-source tools only.

## Documents

- `docs/DESIGN.html` — design and decisions
- `docs/SPEC.md` — implementation spec, down to table columns and API fields (kept in sync with the code)

## Status

Phase 1 (Discovery) — design and spec under review. Setup and run instructions will be added as the services are built.

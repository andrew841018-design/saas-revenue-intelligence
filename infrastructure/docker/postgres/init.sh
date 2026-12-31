#!/usr/bin/env bash
# First-run Postgres init (SPEC §3): create databases and login roles only.
# Grants are not written here; they live in dbt.
# Shell instead of .sql because passwords come from environment variables.
set -euo pipefail

: "${MOCKS_APP_PASSWORD:?MOCKS_APP_PASSWORD is required}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  --set=mocks_app_password="$MOCKS_APP_PASSWORD" <<'SQL'
CREATE ROLE mocks_app LOGIN PASSWORD :'mocks_app_password';
CREATE DATABASE mocks OWNER mocks_app;
SQL

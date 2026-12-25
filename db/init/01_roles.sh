#!/bin/bash
# One role per component, each with only what it needs. Runs once, on an empty data directory.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v pipeline_pw="$PIPELINE_PASSWORD" -v source_pw="$SOURCE_PASSWORD" \
  -v exporter_pw="$EXPORTER_PASSWORD" -v airflow_pw="$AIRFLOW_DB_PASSWORD" <<'SQL'
CREATE ROLE pipeline   LOGIN PASSWORD :'pipeline_pw';
CREATE ROLE source_app LOGIN PASSWORD :'source_pw';
CREATE ROLE exporter   LOGIN PASSWORD :'exporter_pw' CONNECTION LIMIT 5;
CREATE ROLE airflow    LOGIN PASSWORD :'airflow_pw';
CREATE DATABASE airflow OWNER airflow;
SQL

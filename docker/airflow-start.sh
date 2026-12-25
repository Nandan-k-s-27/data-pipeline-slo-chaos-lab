#!/bin/bash
# `airflow standalone` without the triggerer, which these DAGs do not use. That saves about 200 MB.
# If any process ends, the container ends, so a half-dead Airflow cannot look alive.
set -euo pipefail

airflow db migrate
airflow api-server --workers 1 &
api_server=$!
# Tasks report to the API server. A scheduler that starts first loses the first run of every DAG.
until curl -fs -o /dev/null http://localhost:8080/api/v2/monitor/health; do
  kill -0 "$api_server"      # ends the script, and with it the container, if the server has died
  sleep 1
done
airflow dag-processor &
airflow scheduler &
wait -n || true
exit 1

#!/bin/bash
# `airflow standalone` without the triggerer, which these DAGs do not use. That saves about 200 MB.
# If any process ends, the container ends, so a half-dead Airflow cannot look alive.
set -euo pipefail

airflow db migrate
airflow api-server --workers 1 &
airflow dag-processor &
airflow scheduler &
wait -n || true
exit 1

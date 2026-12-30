#!/usr/bin/env bash
# Wait for a kestrel_pipeline run to finish, then print every task's state.
#   bash scripts/wait_dag.sh "<run_id>"        (run from M3/)
set -u
RUN_ID="$1"
while true; do
  STATE=$(docker compose exec -T airflow airflow dags state kestrel_pipeline "$RUN_ID" 2>/dev/null | tail -1 | tr -d '\r')
  case "$STATE" in
    success|failed) break ;;
  esac
  sleep 20
done
echo "DAG run $RUN_ID: $STATE"
docker compose exec -T airflow airflow tasks states-for-dag-run kestrel_pipeline "$RUN_ID" -o plain 2>/dev/null \
  | awk '{print $3, $4, $5}'

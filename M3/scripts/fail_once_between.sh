#!/usr/bin/env bash
# Arm FAIL_ONCE for exactly one run: wait until run A's warehouse_load succeeded, set FAIL_ONCE=true,
# wait until run B's warehouse_load succeeded (after its retry), then delete the Variable.
#   bash scripts/fail_once_between.sh <run_A> <run_B>      (run from M3/)
set -u
A="$1"; B="$2"
state() { docker compose exec -T airflow airflow tasks state kestrel_pipeline warehouse_load "$1" 2>/dev/null | tail -1 | tr -d '\r'; }
until [ "$(state "$A")" = "success" ]; do sleep 10; done
docker compose exec -T airflow airflow variables set FAIL_ONCE true >/dev/null 2>&1 && echo "FAIL_ONCE armed after $A loaded"
until [ "$(state "$B")" = "success" ]; do sleep 10; done
docker compose exec -T airflow airflow variables delete FAIL_ONCE >/dev/null 2>&1 && echo "FAIL_ONCE removed after $B loaded"

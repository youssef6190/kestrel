"""Kestrel: the whole M1 + M2 pipeline as one Airflow DAG.

    ingest -> validate -> clean_integrate -> warehouse_load
           -> stream_analytics [create_topics -> replay -> consume -> windows -> spark_analyses]
           -> metrics -> dashboard_prep -> checks

* Every task calls an existing function (``kestrel_m3.stages``, which calls M1/M2) and hands its
  result to the next task through files (output/pipeline) and tables (PostgreSQL), never XCom:
  the tasks return nothing, so nothing is pushed.
* Every task is idempotent; ``checks`` proves it (the M2 run-twice test + run-against-run).
  A retried replay or consume first recreates the topics it writes, so a half-done try never
  leaves duplicates behind.
* ``retries=2``, ``retry_delay=30 s``. Fail-and-retry test: set the Airflow Variable
  ``FAIL_ONCE=true`` and the load crashes on its first try, after committing; the retry must
  leave the same row counts and checksums as a clean run.
* Manual trigger only (``schedule=None``) and one run at a time: two runs would share the topics.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import DAG, TaskGroup, Variable, get_current_context, task

DEFAULT_ARGS = {
    "owner": "tata",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
}


def _run_id() -> str:
    return get_current_context()["run_id"]


with DAG(
    dag_id="kestrel_pipeline",
    description="Kestrel: raw pack -> warehouse -> stream -> Spark -> metrics -> dashboard marts -> checks",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["kestrel", "m3"],
    doc_md=__doc__,
) as dag:

    @task
    def ingest() -> None:
        from kestrel_m3 import stages
        stages.ingest()

    @task
    def validate() -> None:
        from kestrel_m3 import stages
        stages.validate()

    @task(execution_timeout=timedelta(minutes=45))
    def clean_integrate() -> None:
        from kestrel_m3 import stages
        stages.clean_integrate()

    @task(execution_timeout=timedelta(minutes=30))
    def warehouse_load() -> None:
        from kestrel_m3 import stages
        ctx = get_current_context()
        fail_once = Variable.get("FAIL_ONCE", default="false").strip().lower() == "true"
        first_try = ctx["ti"].try_number == 1
        if fail_once and first_try:
            print("FAIL_ONCE is set: this first try will crash after the load commits", flush=True)
        stages.warehouse_load(ctx["run_id"], fail_after_commit=fail_once and first_try)

    with TaskGroup("stream_analytics",
                   tooltip="Kafka replay to EOS, consumer, windows, then the Spark analyses") as stream_analytics:

        @task
        def create_topics() -> None:
            from kestrel_m3 import stages
            stages.stream_create_topics()

        @task(execution_timeout=timedelta(minutes=20))
        def replay() -> None:
            from kestrel_m3 import stages
            stages.stream_replay(retry=get_current_context()["ti"].try_number > 1)

        @task(execution_timeout=timedelta(minutes=20))
        def consume() -> None:
            from kestrel_m3 import stages
            stages.stream_consume(retry=get_current_context()["ti"].try_number > 1)

        @task(execution_timeout=timedelta(minutes=10))
        def windows() -> None:
            from kestrel_m3 import stages
            stages.stream_windows()

        @task(execution_timeout=timedelta(minutes=40))
        def spark_analyses() -> None:
            from kestrel_m3 import stages
            stages.spark_analyses()

        create_topics() >> replay() >> consume() >> windows() >> spark_analyses()

    @task(execution_timeout=timedelta(minutes=20))
    def metrics() -> None:
        from kestrel_m3 import stages
        stages.metrics()

    @task
    def dashboard_prep() -> None:
        from kestrel_m3 import stages
        stages.dashboard_prep(_run_id())

    @task(retries=0, execution_timeout=timedelta(minutes=30))
    def checks() -> None:
        from kestrel_m3 import checks as c, stages
        run_id = _run_id()
        try:
            c.run(run_id)
        except Exception:
            stages.finish_run(run_id, "failed")
            raise
        stages.finish_run(run_id, "passed")

    (ingest() >> validate() >> clean_integrate() >> warehouse_load() >> stream_analytics
     >> metrics() >> dashboard_prep() >> checks())

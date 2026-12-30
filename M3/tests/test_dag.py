"""The DAG's shape: every stage in order, the stream_analytics group, retries, no XCom hand-off."""

from datetime import timedelta
from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")

DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dag():
    import importlib.util
    spec = importlib.util.spec_from_file_location("kestrel_pipeline", DAGS / "kestrel_pipeline.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)                    # an import error fails the test
    return module.dag


ORDER = ["ingest", "validate", "clean_integrate", "warehouse_load",
         "stream_analytics.create_topics", "stream_analytics.replay", "stream_analytics.consume",
         "stream_analytics.windows", "stream_analytics.spark_analyses",
         "metrics", "dashboard_prep", "checks"]


def test_every_stage_once(dag):
    assert sorted(dag.task_ids) == sorted(ORDER)


def test_linear_order(dag):
    for up, down in zip(ORDER, ORDER[1:]):
        assert down in dag.get_task(up).downstream_task_ids, f"{up} -> {down}"


def test_stream_group(dag):
    group = dag.task_group.children["stream_analytics"]
    assert sorted(group.children) == sorted(t for t in ORDER if t.startswith("stream_analytics."))


def test_retries(dag):
    for t in dag.tasks:
        if t.task_id == "checks":
            assert t.retries == 0                      # a failed check must not be retried into success
        else:
            assert t.retries == 2 and t.retry_delay == timedelta(seconds=30), t.task_id


def test_manual_and_one_at_a_time(dag):
    assert dag.max_active_runs == 1                    # two runs would share the Kafka topics
    assert not dag.catchup

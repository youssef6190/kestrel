"""The MCP server's tools against the live warehouse (after a DAG run): guards, cap, timeout, log."""

import json

import pytest

import server


def _db_ok() -> bool:
    try:
        server.connect().close()
        return True
    except Exception:                                   # noqa: BLE001
        return False


pytestmark = [pytest.mark.db, pytest.mark.skipif(not _db_ok(), reason="warehouse / kestrel_ro not reachable")]


def last_log() -> dict:
    return json.loads(server.LOG.read_text(encoding="utf-8").strip().splitlines()[-1])


def test_good_query_and_log():
    out = server.run_query("SELECT count(*) AS n FROM fact_session")
    assert out.splitlines()[0] == "n" and int(out.splitlines()[1]) > 0
    e = last_log()
    assert e["tool"] == "run_query" and e["status"] == "ok" and "fact_session" in e["sql"] and e["time_utc"]


@pytest.mark.parametrize("sql", ["DROP TABLE fact_session", "SELECT 1; DELETE FROM fact_session",
                                 "WITH d AS (DELETE FROM fact_session RETURNING 1) SELECT * FROM d"])
def test_refusals_are_logged(sql):
    assert server.run_query(sql).startswith("REFUSED")
    e = last_log()
    assert e["status"] == "refused" and e["sql"] == sql


def test_database_refuses_writes_even_without_the_parser():
    import psycopg2
    with pytest.raises(psycopg2.Error):
        conn = server.connect()
        try:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM fact_session WHERE false")
        finally:
            conn.close()


def test_row_cap():
    out = server.run_query("SELECT session_id FROM fact_session")
    lines = [l for l in out.strip().splitlines() if l.strip()]
    assert len(lines) == 1 + server.MAX_ROWS + 1 and "only the first" in lines[-1]


def test_statement_timeout():
    out = server.run_query("SELECT count(*) FROM fact_prompt_turn a CROSS JOIN fact_prompt_turn b")
    assert out.startswith("ERROR") and "timeout" in out
    assert last_log()["status"] == "timeout"


def test_describe_and_list():
    assert "fact_session" in server.list_tables()
    d = server.describe_table("fact_session")
    assert "first_violation_after_injection_utc" in d and "rogue" in d.lower()
    assert server.describe_table("no_such_table").startswith("ERROR")

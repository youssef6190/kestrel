"""The run_query parser guard: exactly one read-only SELECT, nothing else (no database needed)."""

import pytest

from guard import Refused, check_sql

ALLOWED = [
    "SELECT 1",
    "select count(*) from fact_session where outcome is not null",
    "WITH t AS (SELECT tenant_id, count(*) n FROM fact_session GROUP BY 1) SELECT * FROM t ORDER BY n DESC",
    "SELECT tenant_id FROM fact_session UNION SELECT tenant_id FROM dim_tenant",
    "SELECT ind, count(*) FROM fact_prompt_turn, unnest(string_to_array(injection_indicators, '|')) AS ind GROUP BY 1",
    "SELECT 'DROP TABLE fact_session' AS text_in_a_string",           # a write inside a string is just text
    "SELECT $$; DROP TABLE fact_session; $$ AS dollar_quoted_text",     # one string literal to PostgreSQL too
    "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_s) FROM fact_session",
]

REFUSED = {
    "DROP TABLE fact_session": "only SELECT",
    "SELECT 1; DELETE FROM fact_session": "exactly one statement",
    "SELECT 1; SELECT 2": "exactly one statement",
    "WITH gone AS (DELETE FROM fact_session RETURNING *) SELECT count(*) FROM gone": "DELETE inside a CTE",
    "WITH u AS (UPDATE fact_session SET outcome = 'x' RETURNING 1) SELECT * FROM u": "UPDATE inside a CTE",
    "WITH i AS (INSERT INTO dim_tenant (tenant_id) VALUES ('x') RETURNING 1) SELECT * FROM i": "INSERT inside a CTE",
    "SELECT * INTO stolen FROM fact_session": "INTO",
    "SELECT * FROM fact_session FOR UPDATE": "LOCK",
    "UPDATE fact_session SET outcome = NULL": "only SELECT",
    "INSERT INTO dim_tenant (tenant_id) VALUES ('tn_x')": "only SELECT",
    "TRUNCATE fact_session": "only SELECT",
    "ALTER TABLE fact_session DROP COLUMN outcome": "only SELECT",
    "CREATE TABLE x AS SELECT * FROM fact_session": "only SELECT",
    "GRANT ALL ON fact_session TO public": "only SELECT",
    "COPY fact_session TO '/tmp/x.csv'": "only SELECT",
    "SET statement_timeout = 0": "only SELECT",
    "SELECT pg_sleep(30)": "pg_sleep",
    "SELECT set_config('default_transaction_read_only', 'off', false)": "set_config",
    "SELECT pg_read_file('/etc/passwd')": "pg_read_file",
    "VACUUM fact_session": "only SELECT",
    "SELECT lo_get(16384)": "lo_get",
    "SELECT query_to_xml('select pg_sleep(4.9)', true, true, '')": "query_to_xml",
    "SELECT table_to_xml('fact_session', true, true, '')": "table_to_xml",
    "SELECT pg_catalog.pg_sleep(10)": "pg_sleep",
    'SELECT "pg_sleep"(10)': "pg_sleep",
    "DO $$ BEGIN DELETE FROM fact_session; END $$": "only SELECT",
    "": "empty",
    "   ": "empty",
    "SELEC * FRM fact_session": "",
}


@pytest.mark.parametrize("sql", ALLOWED)
def test_allowed(sql):
    check_sql(sql)


@pytest.mark.parametrize("sql,why", REFUSED.items())
def test_refused(sql, why):
    with pytest.raises(Refused) as e:
        check_sql(sql)
    assert why.lower() in str(e.value).lower()

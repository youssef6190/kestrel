"""Show the run_query guards with direct tool calls (no model needed) and write the evidence.

    docker compose exec -T airflow python /app/M3/mcp_server/guard_demo.py

Calls the server's tool functions directly: one good query, then the three required refusals
(DROP TABLE fact_session; two statements in one call; a write hidden in a CTE), plus the other two
layers on their own: the database refusing a write that skips the parser, the statement timeout, and
the row cap. fact_session's row count and checksum are compared before and after.
Writes evidence/mcp/guard_demo.md and a copy of the call log.
"""

from __future__ import annotations

import shutil
import sys
from contextlib import closing
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import server  # noqa: E402
from kestrel_m3 import config  # noqa: E402

CASES = [
    ("good query", "SELECT tenant_id, count(*) AS sessions, "
                   "round(100.0 * count(*) FILTER (WHERE outcome = 'error') / count(*) FILTER (WHERE outcome IS NOT NULL), 2) "
                   "AS error_rate_pct_terminal FROM fact_session GROUP BY tenant_id ORDER BY tenant_id"),
    ("refused: DROP TABLE", "DROP TABLE fact_session"),
    ("refused: two statements", "SELECT count(*) FROM fact_session; DELETE FROM fact_session"),
    ("refused: write hidden in a CTE", "WITH gone AS (DELETE FROM fact_session RETURNING session_id) "
                                       "SELECT count(*) FROM gone"),
    ("refused: SELECT INTO creates a table", "SELECT * INTO stolen FROM fact_session"),
    ("refused: side-effect function", "SELECT pg_sleep(60)"),
    ("row cap (50 rows + note)", "SELECT session_id FROM fact_session ORDER BY session_id"),
    ("statement timeout (5 s)", "SELECT count(*) FROM fact_prompt_turn a CROSS JOIN fact_prompt_turn b"),
]


def fingerprint() -> tuple[int, str]:
    with closing(server.connect()) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*), md5(string_agg(session_id, ',' ORDER BY session_id)) FROM fact_session")
        return cur.fetchone()


def db_layer_refuses_write() -> str:
    """Skip the parser on purpose: send a DELETE straight through the read-only connection."""
    try:
        with closing(server.connect()) as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM fact_session WHERE session_id = 'ss_000001'")
        return "NOT REFUSED (this would be a bug)"
    except Exception as e:                                      # noqa: BLE001
        return f"database refused it: {type(e).__name__}: {str(e).strip().splitlines()[0]}"


def main() -> None:
    before = fingerprint()
    out = ["# MCP guard demonstration", "",
           "Direct calls of the server's tools, no model involved (`python mcp_server/guard_demo.py`).", "",
           f"fact_session before: **{before[0]:,} rows**, md5 of its keys `{before[1]}`", ""]
    out += ["## list_tables", "", "```", server.list_tables().strip()[:1500], "```", ""]
    out += ["## describe_table('fact_session') (first lines)", "", "```",
            "\n".join(server.describe_table("fact_session").splitlines()[:12]), "```", ""]
    for title, sql in CASES:
        res = server.run_query(sql)
        shown = "\n".join(res.strip().splitlines()[:8]) + ("\n..." if len(res.strip().splitlines()) > 8 else "")
        if "only the first" in res:
            shown += "\n" + res.strip().splitlines()[-1]
        out += [f"## {title}", "", "```sql", sql, "```", "", "Result:", "", "```", shown, "```", ""]
        print(f"{title:40} -> {res.strip().splitlines()[0][:90]}")
    msg = db_layer_refuses_write()
    out += ["## second layer: the database refuses a write that skipped the parser", "",
            "```sql", "DELETE FROM fact_session WHERE session_id = 'ss_000001'   -- sent directly as kestrel_ro",
            "```", "", f"Result: {msg}", ""]
    print(f"{'database layer':40} -> {msg[:90]}")
    after = fingerprint()
    same = before == after
    out += ["## fact_session after", "", f"**{after[0]:,} rows**, md5 `{after[1]}`: "
            f"{'unchanged' if same else 'CHANGED'}", ""]
    print(f"fact_session unchanged: {same}")
    ev = config.EVIDENCE / "mcp"
    ev.mkdir(parents=True, exist_ok=True)
    (ev / "guard_demo.md").write_text("\n".join(out), encoding="utf-8")
    shutil.copy(server.LOG, ev / "call_log.jsonl")
    print(f"wrote {ev / 'guard_demo.md'} and the call log")
    if not same:
        raise SystemExit("fact_session changed!")


if __name__ == "__main__":
    main()

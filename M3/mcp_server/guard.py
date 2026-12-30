"""The run_query guard: exactly one read-only SELECT, checked by a SQL parser (sqlglot), not a regex.

This is one of three layers. The other two do not trust it:
  1. this parser check (refuses before anything reaches the database);
  2. the database role kestrel_ro: SELECT-only grants and read-only transactions, so PostgreSQL itself
     refuses any write the parser might miss;
  3. a statement timeout and a row cap, so even a valid SELECT cannot hang or flood the caller.
"""

from __future__ import annotations

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError

# nodes that change data, schema, settings or locks: refused wherever they appear in the tree
# (a DELETE inside a CTE is still a DELETE)
WRITE_NODES: tuple[type[exp.Expression], ...] = (
    exp.Insert, exp.Update, exp.Delete, exp.Merge, exp.Create, exp.Drop, exp.Alter, exp.TruncateTable,
    exp.Copy, exp.Command, exp.Set, exp.Grant, exp.Into, exp.Lock, exp.Transaction, exp.Commit, exp.Rollback,
)
# functions with side effects (sleeping, files, other sessions, settings): refused by name
BLOCKED_FUNCTIONS = {
    "pg_sleep", "pg_sleep_for", "pg_sleep_until", "set_config", "pg_terminate_backend", "pg_cancel_backend",
    "pg_read_file", "pg_read_binary_file", "pg_ls_dir", "pg_stat_file", "lo_import", "lo_export", "lo_unlink",
    "dblink", "dblink_exec", "pg_advisory_lock", "pg_advisory_xact_lock", "pg_reload_conf", "pg_rotate_logfile",
    "nextval", "setval", "txid_current",
}
# whole families: large objects, server files, directory listings, and the *_to_xml functions that run
# SQL given as a string (the parser cannot see inside it: query_to_xml('select pg_sleep(5)', ...))
BLOCKED_PREFIXES = ("lo_", "pg_read", "pg_ls", "pg_stat_file", "pg_file", "dblink", "query_to_xml", "table_to_xml",
                    "cursor_to_xml", "schema_to_xml", "database_to_xml")


class Refused(ValueError):
    """The SQL is not exactly one read-only SELECT."""


def check_sql(sql: str) -> exp.Expression:
    """Return the parsed statement if ``sql`` is exactly one read-only SELECT; raise ``Refused`` otherwise."""
    if not sql or not sql.strip():
        raise Refused("empty query")
    try:
        statements = [s for s in sqlglot.parse(sql, read="postgres") if s is not None]
    except ParseError as e:
        raise Refused(f"not valid PostgreSQL: {str(e).splitlines()[0]}") from None
    if len(statements) != 1:
        raise Refused(f"exactly one statement per call; this has {len(statements)}")
    stmt = statements[0]
    if not isinstance(stmt, exp.Query):            # Select, Union, Intersect, Except (WITH ... SELECT included)
        raise Refused(f"only SELECT is allowed; this is {stmt.key.upper()}")
    for node in stmt.walk():
        if isinstance(node, WRITE_NODES):
            where = "inside a CTE" if node.find_ancestor(exp.CTE) else "inside the SELECT"
            raise Refused(f"{node.key.upper()} {where} is not allowed: read-only access")
        if isinstance(node, (exp.Anonymous, exp.Func)):
            name = (node.name if isinstance(node, exp.Anonymous) else node.sql_name()).lower()
            if name in BLOCKED_FUNCTIONS or name.startswith(BLOCKED_PREFIXES):
                raise Refused(f"function {name}() is not allowed")
    return stmt

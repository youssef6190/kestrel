"""The ``checks`` task: is the warehouse the same however often the pipeline runs?

1. **The M2 run-twice test, inside the DAG.** Snapshot every table the pipeline writes, load the
   same star tables again (``kestrel_m2.warehouse.load``), snapshot again: the second load must
   insert, update and delete nothing, and every row count and checksum must be equal.
2. **DAG against DAG.** The snapshot is saved per run; it must equal the snapshot of the previous
   successful run (the whole DAG ran again, from the raw files, and changed nothing).

A checksum is ``md5`` over the md5 of every row, rows sorted by their own md5, so it works for any
table or materialized view without knowing its key. ``loaded_at`` is part of the row, so even a
rewrite of identical values that touched timestamps would show. ``kestrel_ops`` (run metadata:
"data as of") is excluded on purpose: it is meant to change on every run.
"""

from __future__ import annotations

import json
import time

import pandas as pd

from kestrel_m2 import config as m2

from . import config


LOAD_TIME_COLUMNS = ("loaded_at", "processed_at", "ingested_at")    # when a row was written, not what it says


def snapshot(schemas: list[str] | None = None) -> pd.DataFrame:
    """(schema, table, kind, rows, md5, content_md5) for every table and materialized view in ``schemas``.

    ``md5`` covers whole rows, load timestamps included: equal only if nothing was rewritten.
    ``content_md5`` leaves the load timestamps out: equal whenever the data is the same, so it also
    compares two separate databases (a clean clone against this one).
    """
    import psycopg2
    schemas = schemas or config.CHECKED_SCHEMAS
    drop = "".join(f" - '{c}'" for c in LOAD_TIME_COLUMNS)
    conn = psycopg2.connect(m2.psycopg_dsn())
    rows = []
    try:
        with conn.cursor() as cur:
            cur.execute("""SELECT n.nspname, c.relname, CASE c.relkind WHEN 'm' THEN 'matview' ELSE 'table' END
                           FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                           WHERE n.nspname = ANY(%s) AND c.relkind IN ('r', 'm') ORDER BY 1, 2""", (schemas,))
            for schema, name, kind in cur.fetchall():
                cur.execute(f"""SELECT count(*), coalesce(md5(string_agg(h, '' ORDER BY h)), ''),
                                       coalesce(md5(string_agg(c, '' ORDER BY c)), '')
                                FROM (SELECT md5(t::text) AS h, md5((to_jsonb(t){drop})::text) AS c
                                      FROM "{schema}"."{name}" t) x""")
                n, digest, content = cur.fetchone()
                rows.append({"schema": schema, "table": name, "kind": kind, "rows": n, "md5": digest,
                             "content_md5": content})
    finally:
        conn.close()
    return pd.DataFrame(rows, columns=["schema", "table", "kind", "rows", "md5", "content_md5"])


def compare(a: pd.DataFrame, b: pd.DataFrame, la: str, lb: str) -> pd.DataFrame:
    m = a.merge(b, on=["schema", "table", "kind"], how="outer", suffixes=(f"_{la}", f"_{lb}"), indicator=True)
    m["rows_equal"] = m[f"rows_{la}"] == m[f"rows_{lb}"]
    m["checksum_equal"] = m[f"md5_{la}"] == m[f"md5_{lb}"]
    if f"content_md5_{la}" in m and f"content_md5_{lb}" in m:
        m["content_equal"] = m[f"content_md5_{la}"] == m[f"content_md5_{lb}"]
    return m.drop(columns="_merge")


def read_snapshot(path) -> pd.DataFrame:
    """A saved snapshot; an empty table's md5 is '' and must stay '' (not NaN) to compare equal."""
    return pd.read_csv(path, dtype={"md5": str, "content_md5": str}, keep_default_na=False)


def input_fingerprint() -> dict[str, str]:
    """sha256 of every raw file this run read (from the ingest task's catalogue)."""
    from .stages import STAGING
    cat = pd.read_parquet(STAGING / "catalog.parquet", columns=["file_name", "content_sha256"])
    return dict(sorted(zip(cat.file_name, cat.content_sha256)))


def previous_snapshot(run_id: str) -> tuple[str, pd.DataFrame, dict | None] | None:
    """The snapshot (and input fingerprint) of the most recent *other* run that got as far as checks,
    whatever its result: a baseline that never moves would fail every run after a legitimate change."""
    this = config.run_dir(run_id).name
    snaps = [p for p in config.RUNS.glob("*/snapshot.csv") if p.parent.name != this]
    if not snaps:
        return None
    latest = max(snaps, key=lambda p: p.stat().st_mtime).parent
    inputs = latest / "inputs.json"
    return latest.name, read_snapshot(latest / "snapshot.csv"), (json.loads(inputs.read_text()) if inputs.exists()
                                                                  else None)


def run(run_id: str) -> dict:
    from kestrel_m2 import warehouse
    from .stages import StageError, read_star
    t0 = time.time()
    rd = config.run_dir(run_id)
    (rd / "checks_passed.txt").unlink(missing_ok=True)

    # 1 run-twice: reload the same star tables
    before = snapshot()
    before.to_csv(rd / "snapshot.csv", index=False)
    inputs = input_fingerprint()
    (rd / "inputs.json").write_text(json.dumps(inputs, indent=2), encoding="utf-8")
    stats = warehouse.load(read_star(), log=lambda m: None)
    stats.to_csv(rd / "run_twice_second_load.csv", index=False)
    after = snapshot()
    twice = compare(before, after, "run1", "run2")
    twice.to_csv(rd / "run_twice_check.csv", index=False)
    touched = int(stats[["inserted", "updated", "deleted"]].sum().sum())
    ok_twice = bool(twice.rows_equal.all() and twice.checksum_equal.all() and touched == 0)
    print(f"[{time.time() - t0:6.1f}s] run-twice: second load touched {touched} rows; "
          f"{int(twice.checksum_equal.sum())}/{len(twice)} tables identical -> {'PASSED' if ok_twice else 'FAILED'}",
          flush=True)

    # 2 this run against the previous run (same raw files -> must be identical)
    prev = previous_snapshot(run_id)
    result = {"tables": len(before), "rows": int(before.rows.sum()), "run_twice": ok_twice,
              "second_load_touched_rows": touched, "previous_run": None, "same_inputs_as_previous": None,
              "same_as_previous_run": None}
    if prev is not None:
        name, snap, prev_inputs = prev
        across = compare(snap, before, "previous", "this")
        across.to_csv(rd / "compare_with_previous_run.csv", index=False)
        same = bool(across.rows_equal.all() and across.checksum_equal.all())
        same_inputs = prev_inputs is None or prev_inputs == inputs     # older runs did not record their inputs
        result.update(previous_run=name, same_inputs_as_previous=same_inputs, same_as_previous_run=same)
        diff = across[~(across.rows_equal & across.checksum_equal)]
        print(f"against previous run {name}: {'IDENTICAL' if same else 'DIFFERENT'} "
              f"({len(across) - len(diff)}/{len(across)} tables)", flush=True)
        if len(diff):
            print(diff[["schema", "table", "rows_previous", "rows_this", "checksum_equal"]].to_string(index=False))
        if not same_inputs:
            print("the raw files changed since that run: a difference is expected, not a failure", flush=True)
    else:
        print("no previous run to compare with (first run)", flush=True)

    # 3 sanity: the pipeline produced what the dashboard needs
    counts = before.set_index(["schema", "table"]).rows
    empty = [f"{s}.{t}" for (s, t), n in counts.items()
             if n == 0 and t in ("fact_session", "fact_tool_call", "stream_curated_event", "required_metrics")]
    result["empty_core_tables"] = empty

    pd.Series(result).to_json(rd / "checks.json", indent=2)
    failed = [] if ok_twice else ["run-twice"]
    if result["same_as_previous_run"] is False and result["same_inputs_as_previous"]:
        failed.append("same raw files as the previous run, but a different warehouse")
    if empty:
        failed.append(f"empty tables {empty}")
    if failed:
        raise StageError("checks failed: " + "; ".join(failed))
    (rd / "checks_passed.txt").write_text(run_id, encoding="utf-8")
    return result

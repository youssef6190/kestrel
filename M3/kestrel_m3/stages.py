"""The pipeline stages the DAG runs, one function per task.

Each function calls the existing M1/M2 code in the same order as ``kestrel_m2.build`` (and the
M2 stream and Spark jobs) and hands its result to the next stage through **files and tables**,
never XCom:

    ingest           raw pack -> staging/catalog.parquet                      (file catalogue)
    validate         raw pack -> staging/gate_verdicts.parquet                (Pydantic gate, every record)
    clean_integrate  M1 cleaning + gate agreement + Pandera zones + DuckDB policies + star model
                     -> warehouse/parquet/*.parquet (the star tables), the lake
    warehouse_load   Parquet -> PostgreSQL kestrel_dw (idempotent upsert + prune, aggregates)
    stream_*         topics -> replay to EOS -> consumer -> tumbling windows   (Kafka -> kestrel_dw)
    spark_analyses   the ten M2 analyses                                       (-> kestrel_analytics)
    metrics          the eleven M2 metrics                                     (-> kestrel_analytics)
    dashboard_prep   marts for the dashboard + read-only role + "data as of"   (kestrel_mart, kestrel_ops)
    checks           the M2 run-twice test + comparison with the previous run

Every stage is idempotent: it rebuilds its outputs from its inputs (files are overwritten,
tables are upserted, pruned or replaced in one transaction), so running a stage, or the whole
DAG, again leaves the same result. A stage that finds a broken contract raises, and the task fails.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import pandas as pd

from kestrel_m2 import config as m2

from . import config

STAGING = m2.OUT_DIR / "staging"
PARQUET = m2.OUT_DIR / "warehouse" / "parquet"


class StageError(RuntimeError):
    """A contract or check failed: the task must fail (and not be retried into success)."""


def _log(msg: str, t0: float) -> None:
    print(f"[{time.time() - t0:7.1f}s] {msg}", flush=True)


def _raw_dir() -> Path:
    raw = Path(m2.RAW_DIR).resolve()
    os.environ["KESTREL_RAW_DIR"] = str(raw)
    from kestrel_m1 import readers
    readers.RAW_DIR = raw
    return raw


def _write_json(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, default=str), encoding="utf-8")


# ------------------------------------------------------------------------------ batch: ingest

def ingest() -> dict:
    """Catalogue every raw file (path, format, size, SHA-256, rows, first ingestion time)."""
    from kestrel_m2 import catalog
    t0 = time.time()
    raw = _raw_dir()
    cat = catalog.build_catalog(raw)
    STAGING.mkdir(parents=True, exist_ok=True)
    cat.to_parquet(STAGING / "catalog.parquet", index=False)
    (m2.OUT_DIR / "warehouse").mkdir(parents=True, exist_ok=True)
    cat.drop(columns=["ingested_at"]).to_csv(m2.OUT_DIR / "warehouse" / "source_file_catalog.csv", index=False)
    _log(f"catalogue: {len(cat)} files, {int(cat.row_count.sum()):,} records", t0)
    return {"files": len(cat), "records": int(cat.row_count.sum())}


def validate() -> dict:
    """The Pydantic gate at the file readers: structure first, then every record."""
    from kestrel_m2 import gate
    t0 = time.time()
    raw = _raw_dir()
    try:
        verdicts = pd.concat([gate.validate_file(f, raw) for f in gate.REFERENCE_SOURCES + gate.EVENT_SOURCES],
                             ignore_index=True)
    except gate.ContractError as e:
        raise StageError(f"CONTRACT BROKEN at the file reader: {e}") from e
    STAGING.mkdir(parents=True, exist_ok=True)
    verdicts.to_parquet(STAGING / "gate_verdicts.parquet", index=False)
    refused = int(verdicts.contract_reason.notna().sum())
    _log(f"pydantic gate: {len(verdicts):,} records validated, {refused:,} refused by a record-level contract", t0)
    return {"records": len(verdicts), "refused": refused}


def clean_integrate() -> dict:
    """M1 cleaning, gate agreement, Pandera zones, DuckDB policies, star model, Parquet + lake."""
    t0 = time.time()
    raw = _raw_dir()
    from kestrel_m1 import pipeline
    from kestrel_m2 import catalog, gate, policies_duckdb, schemas, star, storage, warehouse

    cat = pd.read_parquet(STAGING / "catalog.parquet")
    verdicts = pd.read_parquet(STAGING / "gate_verdicts.parquet")
    out = m2.OUT_DIR
    (out / "contracts").mkdir(parents=True, exist_ok=True)
    (out / "warehouse").mkdir(parents=True, exist_ok=True)

    tables = pipeline.build(t0)
    agree = gate.agreement(verdicts, tables["fact_rejected_record"])
    gate.summarise(agree).to_csv(out / "contracts" / "reader_gate_summary.csv", index=False)
    bad = agree[~agree.consistent]
    bad.to_csv(out / "contracts" / "reader_gate_disagreements.csv", index=False)
    if len(bad):
        raise StageError(f"the Pydantic gate disagrees with the M1 reject ladder on {len(bad)} records")
    _log("gate agrees with the M1 reject ladder on every record", t0)

    try:
        curated, q_cur = schemas.enforce_curated(tables, catalog.id_by_file(cat))
    except schemas.ZoneContractError as e:
        raise StageError(f"ZONE CONTRACT BROKEN (raw -> curated): {e}") from e

    pol = policies_duckdb.flatten(raw / "sandbox_policies.json")
    mismatch = policies_duckdb.check_against_m1(pol["dim_policy"], tables["dim_policy"])
    mismatch.to_csv(out / "warehouse" / "policy_flatten_duckdb_vs_m1.csv", index=False)
    if len(mismatch):
        raise StageError(f"DuckDB policy flatten differs from M1 on {len(mismatch)} fields")

    frames = star.build_star(curated, cat, pol)
    try:
        frames, q_wh = schemas.enforce_warehouse(frames)
    except schemas.ZoneContractError as e:
        raise StageError(f"ZONE CONTRACT BROKEN (curated -> warehouse): {e}") from e
    quarantine = (pd.concat([q for q in (q_cur, q_wh) if len(q)], ignore_index=True)
                  if len(q_cur) + len(q_wh) else None)
    if quarantine is not None:
        rej = pd.concat([frames["fact_rejected_record"], star.shape("fact_rejected_record", quarantine)],
                        ignore_index=True).drop_duplicates(["source_file", "source_line"])
        frames["fact_rejected_record"] = rej
    counts = pd.DataFrame([{"table": k, "rows": len(v)} for k, v in frames.items()])
    counts.to_csv(out / "warehouse" / "row_counts.csv", index=False)
    _log(f"star model: {len(frames)} tables, {int(counts.rows.sum()):,} rows "
         f"({len(q_cur)} + {len(q_wh)} rows quarantined by Pandera)", t0)

    warehouse.write_parquet_mirror(frames, PARQUET)
    canonical = tables["canonical_activity"]
    if quarantine is not None:
        bad_keys = set(zip(quarantine.source_file, quarantine.source_line))
        canonical = canonical[[k not in bad_keys for k in zip(canonical.source_file, canonical.source_line)]]
    canonical.to_parquet(out / "warehouse" / "canonical_activity.parquet", index=False)
    layouts = storage.build_layouts(canonical)          # the partitioned lake Spark reads (no benchmark here)
    _log(f"parquet mirror + lake written ({layouts.files.iloc[-1]} lake files)", t0)
    return {"tables": len(frames), "rows": int(counts.rows.sum()), "canonical_rows": len(canonical)}


# ------------------------------------------------------------------------------ warehouse load

def read_star() -> dict[str, pd.DataFrame]:
    from kestrel_m2 import star
    return {t.name: pd.read_parquet(PARQUET / f"{t.name}.parquet") for t in star.TABLES}


def warehouse_load(run_id: str, fail_after_commit: bool = False) -> dict:
    """Idempotent load of the star tables (one transaction) + aggregate refresh.

    ``fail_after_commit`` is the fail-and-retry test: the load commits, then the task crashes
    before it can report. Airflow retries the task, the retry loads the same data again, and the
    warehouse must end up exactly as after a clean run (same row counts and checksums).
    """
    from kestrel_m2 import warehouse
    from . import checks
    t0 = time.time()
    rd = config.run_dir(run_id)
    stats = warehouse.load(read_star(), log=lambda m: _log(m, t0))
    attempt = len(list(rd.glob("load_attempt_*.csv"))) + 1
    stats.to_csv(rd / f"load_attempt_{attempt}.csv", index=False)
    snap = checks.snapshot(["kestrel_dw"])
    snap.to_csv(rd / f"checksums_after_load_attempt_{attempt}.csv", index=False)
    _log(f"loaded kestrel_dw: {int(snap.rows.sum()):,} rows in {len(snap)} tables "
         f"(inserted {int(stats.inserted.sum()):,}, updated {int(stats.updated.sum()):,}, "
         f"deleted {int(stats.deleted.sum()):,})", t0)
    if fail_after_commit:
        raise RuntimeError("FAIL_ONCE: simulated crash after the load committed (first try only)")
    return {"attempt": attempt, "rows": int(snap.rows.sum())}


# ------------------------------------------------------------------------------ stream

def _reset_stream(topics: list[str], groups: list[str]) -> list[str]:
    """Recreate ``topics`` empty and delete the consumer ``groups`` (so they read from offset 0 again)."""
    from kafka.admin import KafkaAdminClient
    from kestrel_m2.stream import producer
    producer.ensure_topics(m2.KAFKA_BOOTSTRAP, reset=True, topics=topics)
    admin = KafkaAdminClient(bootstrap_servers=m2.KAFKA_BOOTSTRAP, client_id="kestrel-m3-admin")
    try:
        existing = {g[0] for g in admin.list_consumer_groups()}
        deleted = [g for g in groups if g in existing]
        if deleted:
            admin.delete_consumer_groups(deleted)
    finally:
        admin.close()
    print(f"topics recreated empty: {topics}; consumer groups reset: {deleted or 'none existed'}", flush=True)
    return deleted


def stream_create_topics() -> dict:
    """Recreate the three topics empty and forget both consumer groups, so the replay starts clean."""
    from kestrel_m2.stream import producer
    groups = _reset_stream(producer.TOPICS, [m2.CONSUMER_GROUP, m2.WINDOW_GROUP])
    return {"topics": producer.TOPICS, "groups_deleted": groups}


def stream_replay(retry: bool = False, rate: float = 400.0) -> dict:
    """Replay stream_events.json into the raw topic at a fixed pace, ending with EOS on every partition.

    A retry first recreates the topics: a failed try may have produced part of the file already, and
    producing it again on top would duplicate those messages.
    """
    from kestrel_m2.stream import producer
    if retry:
        stream_create_topics()
    summary = producer.run(Path(m2.RAW_DIR) / "stream_events.json", m2.KAFKA_BOOTSTRAP, rate)
    _write_json(m2.OUT_DIR / "stream" / "producer_summary.json", summary)
    print(json.dumps(summary, indent=2), flush=True)
    return {"messages": summary["messages"]}


def stream_consume(retry: bool = False) -> dict:
    """The M2 consumer, judging the replay from a fresh state until EOS on every partition.

    It starts only after the replay has finished (the M2 late-start test). A fresh state over a
    recreated topic gives the same verdicts every run, and every write is an upsert; rows an earlier
    replay left behind are pruned afterwards (``_prune_stream``). A retry recreates the curated and
    rejected topics and deletes the consumer group, so it re-reads the raw topic from offset 0 with
    a fresh judge instead of resuming mid-stream without the state of the failed try.
    """
    from kestrel_m2 import warehouse
    from kestrel_m2.stream import consumer
    if retry:
        _reset_stream([m2.TOPIC_CURATED, m2.TOPIC_REJECTED], [m2.CONSUMER_GROUP, m2.WINDOW_GROUP])
    summary = consumer.run(m2.CONSUMER_GROUP, "earliest", idle_timeout=60.0, restore=False)
    _write_json(m2.OUT_DIR / "stream" / "consumer_summary.json", summary)
    print(json.dumps(summary, indent=2, default=str), flush=True)
    if len(summary["eos_seen_on_partitions"]) != m2.TOPIC_PARTITIONS:
        raise StageError(f"consumer stopped before EOS on every partition: {summary['eos_seen_on_partitions']}")
    pruned = _prune_stream({int(p): o for p, o in summary["committed_offsets"].items()})
    if sum(pruned.values()):
        conn = warehouse.connect()
        try:
            with conn, conn.cursor() as cur:
                warehouse.refresh_aggregates(cur, m2.DW_SCHEMA)
        finally:
            conn.close()
    return {"accepted": summary["accepted"], "rejected": summary["rejected"], "pruned": pruned}


def _prune_stream(end_offsets: dict[int, int]) -> dict[str, int]:
    """Delete stream rows this replay did not produce (left by an earlier, different replay).

    The message log keeps only offsets below each partition's end; a curated event needs an
    'accepted' log row at its own offset, a stream reject a 'rejected' one. With an unchanged input
    nothing matches, so the tables (and their checksums) stay identical.
    """
    import psycopg2
    s, raw = m2.DW_SCHEMA, m2.TOPIC_RAW
    conn = psycopg2.connect(m2.psycopg_dsn())
    out = {}
    try:
        with conn, conn.cursor() as cur:
            cur.execute(f"""DELETE FROM {s}.stream_message_log l
                            USING (SELECT unnest(%s::int[]) AS p, unnest(%s::bigint[]) AS e) ends
                            WHERE l.kafka_topic = %s AND l.kafka_partition = ends.p AND l.kafka_offset >= ends.e""",
                        (list(end_offsets), list(end_offsets.values()), raw))
            out["stream_message_log"] = cur.rowcount
            cur.execute(f"""DELETE FROM {s}.stream_message_log WHERE kafka_topic = %s
                            AND NOT (kafka_partition = ANY(%s))""", (raw, list(end_offsets)))
            out["stream_message_log"] += cur.rowcount
            cur.execute(f"""DELETE FROM {s}.stream_curated_event c WHERE NOT EXISTS (
                                SELECT 1 FROM {s}.stream_message_log l
                                WHERE l.kafka_topic = %s AND l.kafka_partition = c.kafka_partition
                                  AND l.kafka_offset = c.kafka_offset AND l.outcome = 'accepted')""", (raw,))
            out["stream_curated_event"] = cur.rowcount
            cur.execute(f"""DELETE FROM {s}.fact_rejected_record r WHERE r.channel = 'stream' AND NOT EXISTS (
                                SELECT 1 FROM {s}.stream_message_log l
                                WHERE l.kafka_topic = r.kafka_topic AND l.kafka_partition = r.kafka_partition
                                  AND l.kafka_offset = r.kafka_offset AND l.outcome = 'rejected')""")
            out["fact_rejected_record (stream)"] = cur.rowcount
    finally:
        conn.close()
    print(f"stale stream rows pruned: {out}", flush=True)
    return out


def stream_windows() -> dict:
    """Tumbling one-minute windows per tenant from the curated topic (M2 bonus).

    Its consumer group is deleted first, so every run (and every retry) recounts the whole curated
    topic instead of resuming with empty counters and overwriting windows with partial counts.
    """
    from kestrel_m2.stream import windows
    from kafka.admin import KafkaAdminClient
    admin = KafkaAdminClient(bootstrap_servers=m2.KAFKA_BOOTSTRAP, client_id="kestrel-m3-admin")
    try:
        if m2.WINDOW_GROUP in {g[0] for g in admin.list_consumer_groups()}:
            admin.delete_consumer_groups([m2.WINDOW_GROUP])
    finally:
        admin.close()
    summary = windows.run(m2.WINDOW_GROUP, idle_timeout=30.0)
    _write_json(m2.OUT_DIR / "stream" / "windows_summary.json", summary)
    print(json.dumps({k: v for k, v in summary.items() if k != "late_examples"}, indent=2, default=str), flush=True)
    if len(summary["eos_partitions"]) != m2.TOPIC_PARTITIONS:
        raise StageError(f"windows stopped before EOS on every curated partition: {summary['eos_partitions']}")
    return {"windows": summary["windows"]}


# ------------------------------------------------------------------------------ spark + metrics

def spark_analyses() -> dict:
    from kestrel_m2.spark import analytics
    res = analytics.run(with_metrics=False)
    if not res["ok"]:
        raise StageError("a Spark analysis failed its validation (see output/pipeline/spark)")
    return res


def metrics() -> dict:
    from kestrel_m2.spark import common, metrics as m2_metrics
    t0 = time.time()
    (m2.OUT_DIR / "metrics").mkdir(parents=True, exist_ok=True)
    common.ensure_analytics_schema()
    spark = common.session("kestrel-m3-metrics")
    try:
        f = common.register_star(spark)
        out = m2_metrics.run(spark, f)
    finally:
        spark.stop()
    _log(f"required metrics: {len(out)} rows -> {m2.ANALYTICS_SCHEMA}.required_metrics", t0)
    return {"rows": len(out)}


# ------------------------------------------------------------------------------ dashboard prep

SQL_DIR = Path(__file__).resolve().parent / "sql"


def dashboard_prep(run_id: str) -> dict:
    """Rebuild the dashboard marts, (re)grant the read-only role, record "data as of".

    One transaction: the dashboard sees either the old marts or the new ones, never none.
    """
    import re

    import psycopg2
    t0 = time.time()
    # the role name and password are pasted into DDL (no bind parameters there): allow safe characters only
    for what, value in (("KESTREL_RO_USER", config.RO_USER), ("KESTREL_RO_PASSWORD", config.RO_PASSWORD)):
        if not re.fullmatch(r"[A-Za-z0-9_]{3,63}", value):
            raise StageError(f"{what} must be 3-63 letters, digits or underscores")
    conn = psycopg2.connect(m2.psycopg_dsn())
    try:
        with conn, conn.cursor() as cur:
            cur.execute((SQL_DIR / "marts.sql").read_text(encoding="utf-8"))
            cur.execute((SQL_DIR / "comments.sql").read_text(encoding="utf-8"))
            cur.execute((SQL_DIR / "readonly_role.sql").read_text(encoding="utf-8")
                        .replace("{ro_user}", config.RO_USER).replace("{ro_password}", config.RO_PASSWORD))
            cur.execute(f"""
                INSERT INTO {config.OPS_SCHEMA}.pipeline_run (run_id, data_as_of, data_window_start, data_window_end)
                SELECT %s, now(), min(start_time_utc), max(coalesce(end_time_utc, start_time_utc))
                FROM kestrel_dw.fact_session
                ON CONFLICT (run_id) DO UPDATE SET data_as_of = EXCLUDED.data_as_of,
                    data_window_start = EXCLUDED.data_window_start, data_window_end = EXCLUDED.data_window_end""",
                        (run_id,))
            cur.execute(f"SELECT matviewname FROM pg_matviews WHERE schemaname = %s ORDER BY 1", (config.MART_SCHEMA,))
            marts = [r[0] for r in cur.fetchall()]
    finally:
        conn.close()
    _log(f"{len(marts)} marts rebuilt in {config.MART_SCHEMA}; data as of now() recorded for {run_id}", t0)
    return {"marts": marts}


def finish_run(run_id: str, status: str) -> None:
    import psycopg2
    conn = psycopg2.connect(m2.psycopg_dsn())
    try:
        with conn, conn.cursor() as cur:
            cur.execute(f"UPDATE {config.OPS_SCHEMA}.pipeline_run SET checks_status = %s, finished_at = now() "
                        f"WHERE run_id = %s", (status, run_id))
    finally:
        conn.close()

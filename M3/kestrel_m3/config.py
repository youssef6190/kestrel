"""Paths and names shared by the DAG stages, the dashboard and the MCP server.

The pipeline itself keeps using M2's configuration (``kestrel_m2.config``): the same
database, schemas, topics and output folder. M3 only adds its own outputs and schemas.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

M3_DIR = Path(__file__).resolve().parents[1]
OUT = Path(os.environ.get("KESTREL_M3_OUT", M3_DIR / "output"))
RUNS = OUT / "runs"                 # one folder per DAG run: load stats, checksums, checks
EVIDENCE = M3_DIR / "evidence"

OPS_SCHEMA = "kestrel_ops"          # run metadata ("data as of"); not part of the warehouse checksums
MART_SCHEMA = "kestrel_mart"        # what the dashboard reads (materialized views over kestrel_dw)

RO_USER = os.environ.get("KESTREL_RO_USER", "kestrel_ro")
RO_PASSWORD = os.environ.get("KESTREL_RO_PASSWORD", "kestrel_ro")

# schemas whose content the run-twice checks compare (everything the pipeline writes)
CHECKED_SCHEMAS = ["kestrel_dw", "kestrel_analytics", MART_SCHEMA]


def run_dir(run_id: str) -> Path:
    """A folder for one DAG run. Airflow run ids contain ':' and '+', which Windows bind mounts refuse."""
    d = RUNS / re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)
    d.mkdir(parents=True, exist_ok=True)
    return d


def ro_dsn() -> str:
    """The warehouse as the read-only role (same host and database as the pipeline's URL)."""
    from sqlalchemy.engine import make_url
    from kestrel_m2 import config as m2
    u = make_url(m2.DB_URL)
    return f"host={u.host} port={u.port or 5432} dbname={u.database} user={RO_USER} password={RO_PASSWORD}"

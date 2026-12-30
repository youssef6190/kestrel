# Kestrel: rogue-agent detection for a multi-tenant AI agent platform

An end-to-end data platform that finds AI agents behaving badly: breaking their tool allowlist, sending data to
hosts they should not reach, or acting on injected instructions. It takes raw agent logs through validation, a
warehouse, a Kafka stream and Spark analytics to a security dashboard and a guarded MCP server.

**Stack:** Python, Airflow, Kafka, PySpark, PostgreSQL, DuckDB, Parquet, Pydantic, Pandera, Streamlit, MCP, Docker

![Fleet overview dashboard](docs/images/01_fleet_overview.png)

## Results

Measured on the project's synthetic data pack (1.17 million event records, 100,000 agent sessions).

| Area | Result |
|---|---|
| Data quality | 1,154,314 records accepted and 13,589 rejected, each with one recorded reason; nothing dropped silently |
| Detection | the main rogue-session rule scores 99.69% precision and 97.75% recall against held-out labels |
| Idempotency | running the pipeline twice gives identical row counts and checksums on 43 of 43 tables |
| Failure recovery | a load that crashes after committing is retried by Airflow and ends identical to a clean run |
| Streaming | 9,574 messages replayed at 400 msg/s: 8,827 accepted, 747 rejected; a late-started consumer misses nothing |
| Storage | 239 MB of CSV becomes 33 MB of partitioned Parquet; DuckDB queries run 12 to 29 times faster on local disk |
| Spark | broadcasting the dimension tables cut one analysis from 6.81 s to 0.98 s |

## How it works

```mermaid
flowchart LR
    raw[("Raw logs<br/>4 formats, 3 clocks")] --> contracts["Pydantic contracts"]
    contracts --> clean["Clean and integrate<br/>UTC times, dedup, rejects"]
    clean --> dw[("PostgreSQL<br/>star schema")]
    clean --> lake[("Partitioned Parquet<br/>DuckDB")]
    raw --> kafka[["Kafka<br/>raw / curated / rejected"]] --> dw
    lake --> spark["PySpark<br/>10 analyses, 11 metrics"]
    dw --> spark --> marts[("Dashboard marts")]
    dw --> marts
    marts --> dash["Streamlit dashboard"]
    marts --> mcp["MCP server<br/>read-only"] --> agent["Analyst agent"]
```

Airflow runs all of it as one DAG of 12 tasks:

![Airflow DAG, all tasks green](docs/images/airflow_graph_all_green.png)

**Letting an AI agent query the warehouse safely.** The MCP server has three independent guards: a SQL parser that
accepts exactly one read-only query, a PostgreSQL role that can only `SELECT`, and a 5-second timeout with a 50-row cap.
If a write gets past the parser, the database still refuses it.

**Investigating one session.** The timeline shows what happened second by second. Here, 5.6 seconds pass between the
injected content and the agent's first violation:

![Session timeline](docs/images/06_session_timeline.png)

## Repository

| Folder | Content |
|---|---|
| [`M1/`](M1/) | cleaning package: readers, clock alignment, deduplication, rejects, alert-to-flow correlation |
| [`M2/`](M2/) | contracts, star schema, idempotent load, Parquet and DuckDB, Kafka stream, Spark analytics |
| [`M3/`](M3/) | Airflow DAG, Streamlit dashboard, MCP server, analyst agent with an evaluation set, synthetic data generator |

Good places to start reading: [`M3/dags/kestrel_pipeline.py`](M3/dags/kestrel_pipeline.py),
[`M2/kestrel_m2/contracts.py`](M2/kestrel_m2/contracts.py),
[`M2/kestrel_m2/stream/consumer.py`](M2/kestrel_m2/stream/consumer.py) and
[`M3/mcp_server/guard.py`](M3/mcp_server/guard.py).

## Running it

The full pipeline needs the data pack, which belongs to the course and is **not included**
(see [`M1/data/README.md`](M1/data/README.md)). With the files in `M1/data/raw/` and at least 8 GB of memory for Docker:

```bash
cd M3
docker compose up -d --build
docker compose exec airflow airflow dags trigger kestrel_pipeline
```

Airflow runs on `localhost:8080` and the dashboard on `localhost:8501`. The passwords in the compose files are defaults
for local use only.

The SQL guard tests run on their own, with only `sqlglot` and `pytest` installed:

```bash
cd M3 && python -m pytest -q tests/test_guard.py
```

The other suites also cover the full data pack, the database and the dashboard, so they need the data or the running stack.

## Team

Built by two people for the Data Engineering course (CSEN1095) at the German University in Cairo, October to
December 2026. Work was shared; the main areas, by commits:

- **[Youssef Ismail](https://github.com/youssef6190):** Docker setup, data profiling, reference data and activity
  cleaning, the star-schema model, and Milestone 3 (Airflow, dashboard, MCP server, analyst agent)
- **[omarkhashab](https://github.com/omarkhashab):** network and security-alert cleaning, the metrics, the warehouse load
  and storage, the Kafka stream and the Spark analytics

This is a code-only copy of the private course repository, so the original commit history is not shown here.

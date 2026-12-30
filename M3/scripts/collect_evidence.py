"""Collect the orchestration evidence into evidence/orchestration/ (run inside the airflow container).

    docker compose exec -T airflow python /app/M3/scripts/collect_evidence.py <clean_run_id> <fail_once_run_id>

* the warehouse_load task logs of the FAIL_ONCE run (attempt 1 = the crash, attempt 2 = the retry);
* row counts + checksums after the clean run's load, after the crashed attempt and after the retry,
  side by side (fail_and_retry_checksums.csv) and summarised (fail_and_retry.md);
* the checks task results (run-twice + run-against-run) of every run.
"""

from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from kestrel_m3 import config  # noqa: E402
from kestrel_m3.checks import read_snapshot  # noqa: E402

LOGS = Path("/opt/airflow/logs/dag_id=kestrel_pipeline")
EV = config.EVIDENCE / "orchestration"


def task_logs(run_id: str, task: str) -> list[Path]:
    return sorted((LOGS / f"run_id={run_id}" / f"task_id={task}").glob("attempt=*.log"))


def readable(path: Path) -> str:
    """Airflow 3 writes JSON lines; keep time, level and message."""
    out = []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        try:
            e = json.loads(line)
            out.append(f"{e.get('timestamp', '')[:23]} {e.get('level', ''):7} {e.get('event', '')}"
                       + (f"\n{e['error_detail']}" if e.get("error_detail") else ""))
        except (json.JSONDecodeError, AttributeError):
            out.append(line)
    return "\n".join(out)


def main(clean: str, failed: str) -> None:
    EV.mkdir(parents=True, exist_ok=True)
    for f in task_logs(failed, "warehouse_load"):
        (EV / f"fail_once_warehouse_load_{f.stem.replace('=', '_')}.log").write_text(readable(f), encoding="utf-8")
    rc, rf = config.run_dir(clean), config.run_dir(failed)
    clean_snap = read_snapshot(rc / "checksums_after_load_attempt_1.csv")
    crash = read_snapshot(rf / "checksums_after_load_attempt_1.csv")
    retry = read_snapshot(rf / "checksums_after_load_attempt_2.csv")
    t = clean_snap[["table", "rows", "md5"]].rename(columns={"rows": "rows_clean_run", "md5": "md5_clean_run"})
    t = t.merge(crash[["table", "rows", "md5"]].rename(columns={"rows": "rows_after_crash", "md5": "md5_after_crash"}),
                on="table").merge(retry[["table", "rows", "md5"]].rename(columns={"rows": "rows_after_retry",
                                                                                   "md5": "md5_after_retry"}), on="table")
    t["retry_equals_clean"] = (t.rows_after_retry == t.rows_clean_run) & (t.md5_after_retry == t.md5_clean_run)
    t.to_csv(EV / "fail_and_retry_checksums.csv", index=False)
    loads = {p.stem: pd.read_csv(p) for p in sorted(rf.glob("load_attempt_*.csv"))}
    for name, df in loads.items():
        df.to_csv(EV / f"fail_once_{name}.csv", index=False)

    checks = {}
    for d in sorted(config.RUNS.iterdir()):
        if (d / "checks.json").exists():
            checks[d.name] = json.loads((d / "checks.json").read_text())
            shutil.copy(d / "checks.json", EV / f"checks_{d.name}.json")
            for f in ("run_twice_check.csv", "compare_with_previous_run.csv"):
                if (d / f).exists():
                    shutil.copy(d / f, EV / f"{d.name}_{f}")

    ok = bool(t.retry_equals_clean.all())
    second = loads.get("load_attempt_2")
    md = ["# Fail-and-retry test (FAIL_ONCE)", "",
          f"Clean run: `{clean}` · FAIL_ONCE run: `{failed}`", "",
          "With the Airflow Variable `FAIL_ONCE=true`, `warehouse_load` loads the warehouse, commits, and then "
          "crashes on its **first try** (`try_number == 1`), before it can report success. Airflow waits "
          "`retry_delay` (30 s) and runs it again (`retries=2`). The retry loads the same Parquet again.", "",
          f"- attempt logs: {', '.join(f'`{p.name}`' for p in sorted(EV.glob('fail_once_warehouse_load_*.log')))}",
          f"- the retry's load touched **{int(second[['inserted', 'updated', 'deleted']].sum().sum()) if second is not None else 'n/a'} rows** "
          "(the crashed attempt had already committed identical data: the upsert skips identical rows)",
          f"- row counts and checksums after the retry equal the clean run's on **{int(t.retry_equals_clean.sum())} of "
          f"{len(t)} tables**: {'PASSED' if ok else 'FAILED'}", "",
          t[["table", "rows_clean_run", "rows_after_retry", "md5_clean_run", "md5_after_retry",
             "retry_equals_clean"]].to_markdown(index=False), "",
          "## The checks task of every run (run-twice inside the DAG + this run against the previous one)", "",
          pd.DataFrame(checks).T[["tables", "rows", "run_twice", "second_load_touched_rows", "previous_run",
                                  "same_as_previous_run"]].to_markdown(), ""]
    (EV / "fail_and_retry.md").write_text("\n".join(md), encoding="utf-8")
    print("\n".join(md[:12]))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])

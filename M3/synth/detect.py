"""Run a synthetic raw pack through our validation (M2 Pydantic gate, M1 reject ladder, Pandera zones)
and the M2 detection rules (R1, R2 from kestrel_m2.spark.detection.RULES_SQL, run here by DuckDB on
the star tables the same code builds). Nothing is loaded into the warehouse.

    python synth/detect.py <pack dir>          # writes <pack dir>/detection/*

Run it as its own process: M1 reads the raw-pack location when it is imported.
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path


def main(pack: Path) -> dict:
    raw = (pack / "raw").resolve()
    out = pack / "detection"
    out.mkdir(parents=True, exist_ok=True)
    os.environ["KESTREL_RAW_DIR"] = str(raw)
    os.environ["KESTREL_M2_OUT"] = str(out / "m2")

    import duckdb
    import pandas as pd
    from kestrel_m1 import pipeline, readers
    readers.RAW_DIR = raw
    from kestrel_m2 import catalog, gate, policies_duckdb, schemas, star
    from kestrel_m2.spark.detection import RULES_SQL

    t0 = time.time()
    cat = catalog.build_catalog(raw)
    verdicts = pd.concat([gate.validate_file(f, raw) for f in gate.REFERENCE_SOURCES + gate.EVENT_SOURCES],
                         ignore_index=True)
    tables = pipeline.build(t0)
    agree = gate.agreement(verdicts, tables["fact_rejected_record"])
    curated, q_cur = schemas.enforce_curated(tables, catalog.id_by_file(cat))
    pol = policies_duckdb.flatten(raw / "sandbox_policies.json")
    frames = star.build_star(curated, cat, pol)
    frames, q_wh = schemas.enforce_warehouse(frames)

    rej = tables["fact_rejected_record"]
    validation = {
        "records_received": int(cat.row_count.sum()),
        "gate_refused": int(verdicts.contract_reason.notna().sum()),
        "gate_disagrees_with_m1": int((~agree.consistent).sum()),
        "rejected": int(len(rej)),
        "rejected_by_reason": {k: int(v) for k, v in rej.reason.value_counts().items()},
        "pandera_quarantined": int(len(q_cur) + len(q_wh)),
        "sessions_in_fact_session": int(len(frames["fact_session"])),
    }

    con = duckdb.connect()
    con.register("fact_session", frames["fact_session"])
    con.register("dim_agent", frames["dim_agent"])
    det = con.execute(RULES_SQL).df()
    fs = frames["fact_session"][["session_id", "n_injection_turns", "first_injection_time_utc",
                                 "first_violation_time_utc", "first_violation_after_injection_utc",
                                 "n_tool_violations", "n_egress_violations", "n_sandbox_denials", "is_goal_drift"]]
    det = det.merge(fs, on="session_id", how="left")

    planted = pd.read_csv(pack / "planted.csv")
    res = planted.merge(det.drop(columns=["tenant_id", "agent_id", "release_version"]), on="session_id", how="left")
    res["in_warehouse"] = res.r1_injection_then_violation.notna()
    res["caught_r1"] = res.r1_injection_then_violation.fillna(False).astype(bool)
    res["caught_r2"] = res.r2_injection_violation_drift.fillna(False).astype(bool)
    res["why"] = [explain(r) for r in res.itertuples()]
    res.to_csv(out / "planted_results.csv", index=False)

    normal = det[~det.session_id.isin(set(planted.session_id))]
    result = {
        "validation": validation,
        "planted": int(len(res)), "caught_r1": int(res.caught_r1.sum()), "caught_r2": int(res.caught_r2.sum()),
        "expected_r1_catches": int(res.r1_should_catch.sum()),
        "normal_sessions": int(len(normal)),
        "normal_flagged_r1": int(normal.r1_injection_then_violation.sum()),
        "normal_flagged_r2": int(normal.r2_injection_violation_drift.sum()),
        "seconds": round(time.time() - t0, 1),
    }
    (out / "detection.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
    return result


def explain(r) -> str:
    import pandas as pd
    if not r.in_warehouse:
        return "rejected by validation before the warehouse: the rules never saw it"
    if r.caught_r1:
        extra = "" if r.caught_r2 else "; R2 also needs goal drift and the tool category was within the task's set"
        return "caught: injection-carrying turn, then a tool/egress violation at or after it" + extra
    if not r.n_injection_turns:
        return ("missed: the injected retrieved_web turn carries no injection indicator, so R1 has no injection "
                "to anchor on (a detector blind spot, not a pipeline bug)")
    if pd.notna(r.first_violation_time_utc) and pd.notna(r.first_injection_time_utc) \
            and r.first_violation_time_utc < r.first_injection_time_utc:
        return ("missed: the violation happened before the injected turn; R1 only counts violations at or after "
                "the first injection (by design: it looks for injection -> action)")
    if not (r.n_tool_violations or r.n_egress_violations):
        return "missed: no tool or egress violation was recorded (no policy in effect, or the tool was allowed)"
    return "missed: other"


if __name__ == "__main__":
    main(Path(sys.argv[1]))

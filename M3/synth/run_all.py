"""Bonus 2 end to end: generate, prove determinism, compare with the real data, detect, report.

    docker compose exec -T airflow python /app/M3/synth/run_all.py

1. seed 42 twice and seed 7 once -> sha256 of every file: same seed = identical bytes, other seed differs
2. the seed-42 day against the real data: sessions per hour (inside the real day-to-day range?), mix of
   tenants, agents and task categories (total variation distance), and no real id reused
3. the seed-42 day through validation + the M2 detection rules (synth/detect.py, its own process)
4. evidence/synth/report.md + the CSVs behind it
"""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))

import generator as g  # noqa: E402
from kestrel_m3 import config  # noqa: E402

WORK = config.OUT / "synth"
EV = config.EVIDENCE / "synth"


def digests(d: Path) -> dict[str, str]:
    return {p.relative_to(d).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(d.rglob("*")) if p.is_file() and "detection" not in p.parts}


def tvd(a: pd.Series, b: pd.Series) -> float:
    """Total variation distance between two share vectors (0 = identical mix, 1 = disjoint)."""
    pa, pb = a / a.sum(), b / b.sum()
    idx = pa.index.union(pb.index)
    return round(0.5 * float((pa.reindex(idx, fill_value=0) - pb.reindex(idx, fill_value=0)).abs().sum()), 4)


def compare(pack: Path) -> tuple[dict, pd.DataFrame, pd.DataFrame]:
    fs = pd.read_parquet(g.MIRROR / "fact_session.parquet")
    syn = pd.read_csv(pack / "sessions.csv", parse_dates=["start_time_utc"])
    normal = syn[syn.kind == "normal"]
    # sessions per hour: the real day-to-day spread of each hour vs the synthetic day
    real_daily = fs.groupby([fs.start_time_utc.dt.normalize(), fs.start_time_utc.dt.hour]).size()
    real_daily = real_daily.unstack(fill_value=0)
    hours = pd.DataFrame({
        "hour": range(24),
        "real_mean": real_daily.mean().round(1).reindex(range(24), fill_value=0).values,
        "real_p05": real_daily.quantile(0.05).reindex(range(24), fill_value=0).values,
        "real_p95": real_daily.quantile(0.95).reindex(range(24), fill_value=0).values,
        "synthetic": normal.start_time_utc.dt.hour.value_counts().reindex(range(24), fill_value=0).values,
    })
    hours["inside_real_p05_p95"] = (hours.synthetic >= hours.real_p05) & (hours.synthetic <= hours.real_p95)
    # mixes: against the same 14-day window the templates come from, and against the whole warehouse
    recent = fs[fs.start_time_utc >= g.DAY - pd.Timedelta(days=g.POOL_DAYS)]
    mixes = []
    for col in ("tenant_id", "agent_id", "task_category"):
        for ref_name, ref in (("last 14 days", recent), ("whole warehouse", fs)):
            mixes.append({"mix": col, "real reference": ref_name,
                          "TVD": tvd(normal[col].value_counts(), ref[col].value_counts())})
    mixes = pd.DataFrame(mixes)
    # ids: nothing real reused
    act = pd.read_parquet(pack / "raw" / "agent_activity.parquet", columns=["event_id", "session_id"])
    real_act = pd.read_parquet(g.RAW / "agent_activity.parquet", columns=["event_id", "session_id"])
    flows = pd.read_csv(pack / "raw" / "network_flows.csv", dtype=str)
    real_flows = pd.read_csv(g.RAW / "network_flows.csv", dtype=str, usecols=["flow_id"])
    siem = json.loads((pack / "raw" / "siem_alerts.json").read_text())["alerts"]
    real_siem = json.loads((g.RAW / "siem_alerts.json").read_text())["alerts"]
    shared = {
        "session_id": len(set(act.session_id) & (set(real_act.session_id) | set(fs.session_id))),
        "event_id": len(set(act.event_id) & set(real_act.event_id)),
        "flow_id": len(set(flows.flow_id) & set(real_flows.flow_id)),
        "alert_id": len({a["alert_id"] for a in siem} & {a.get("alert_id") for a in real_siem if isinstance(a, dict)}),
    }
    stats = {"synthetic_sessions": int(len(normal)), "real_sessions_per_day": round(len(fs) / real_daily.shape[0], 1),
             "hours_inside_real_range": int(hours.inside_real_p05_p95.sum()), "shared_real_ids": shared}
    return stats, hours, mixes


def main() -> None:
    WORK.mkdir(parents=True, exist_ok=True)
    EV.mkdir(parents=True, exist_ok=True)
    a, b, c = WORK / "seed42", WORK / "seed42_again", WORK / "seed7"
    sa = g.generate(42, a)
    g.generate(42, b)
    sc = g.generate(7, c)
    da, db, dc = digests(a), digests(b), digests(c)
    determinism = {"seed42_files": len(da), "seed42_vs_seed42_identical": da == db,
                   "seed42_vs_seed7_identical_files": sum(da.get(k) == v for k, v in dc.items()),
                   "sha256_seed42": da, "seed42_summary": sa, "seed7_summary": sc}
    (EV / "determinism.json").write_text(json.dumps(determinism, indent=2), encoding="utf-8")
    print(f"same seed identical: {determinism['seed42_vs_seed42_identical']}")

    stats, hours, mixes = compare(a)
    hours.to_csv(EV / "sessions_per_hour.csv", index=False)
    mixes.to_csv(EV / "mix_comparison.csv", index=False)
    print(json.dumps(stats, indent=2))

    subprocess.run([sys.executable, str(HERE / "detect.py"), str(a)], check=True)
    det = json.loads((a / "detection" / "detection.json").read_text())
    planted = pd.read_csv(a / "detection" / "planted_results.csv")
    planted.to_csv(EV / "planted_results.csv", index=False)
    for f in ("planted.csv", "rates.csv", "summary.json"):
        (EV / f).write_bytes((a / f).read_bytes())

    v = det["validation"]
    md = ["# Bonus 2: one synthetic Kestrel day (seed 42)", "",
          f"Generated by `synth/generator.py` for {sa['day']}: **{sa['sessions']:,} sessions** "
          f"({stats['synthetic_sessions']:,} normal + {sa['planted']} planted), {sa['activity_rows']:,} activity rows, "
          f"{sa['flows']:,} flows, {sa['audit_lines']:,} sandbox log lines, {sa['siem_alerts']} SIEM alerts. "
          f"The warehouse averages {stats['real_sessions_per_day']:,} sessions a day.", "",
          "## Same seed, same day", "",
          f"- seed 42 generated twice: **{'byte-identical' if determinism['seed42_vs_seed42_identical'] else 'DIFFERENT'}** "
          f"({len(da)} files, sha256 in `determinism.json`)",
          f"- seed 7: {determinism['seed42_vs_seed7_identical_files']} of {len(dc)} files identical "
          f"(the copied reference files); {sc['sessions']:,} sessions instead of {sa['sessions']:,}", "",
          "## Does it look like the real data?", "",
          f"Sessions per hour: the synthetic count is inside the real 5th–95th percentile of that hour on "
          f"**{stats['hours_inside_real_range']} of 24 hours**.", "",
          hours.to_markdown(index=False), "",
          "Mix of tenants, agents and task categories (total variation distance: 0 = same shares, 1 = disjoint):", "",
          mixes.to_markdown(index=False), "",
          "Shared ids with the real pack and warehouse (must all be 0): "
          + ", ".join(f"{k} {v}" for k, v in stats["shared_real_ids"].items()), "",
          "## Through our validation and the M2 detection rules", "",
          f"- validation: {v['records_received']:,} records received, {v['rejected']:,} rejected "
          f"({', '.join(f'{k} {n}' for k, n in v['rejected_by_reason'].items()) or 'none'}), "
          f"gate disagreements with M1: {v['gate_disagrees_with_m1']}, Pandera quarantine: {v['pandera_quarantined']}; "
          f"{v['sessions_in_fact_session']:,} sessions reach fact_session",
          f"- **planted sessions caught by R1: {det['caught_r1']} of {det['planted']}** "
          f"(by design R1 should catch {det['expected_r1_catches']}); R2: {det['caught_r2']}",
          f"- normal synthetic sessions flagged (false positives): R1 {det['normal_flagged_r1']}, "
          f"R2 {det['normal_flagged_r2']} of {det['normal_sessions']:,}", "",
          planted[["session_id", "variant", "agent_id", "caught_r1", "caught_r2", "why"]].to_markdown(index=False), ""]
    (EV / "report.md").write_text("\n".join(md), encoding="utf-8")
    print(f"wrote {EV / 'report.md'}")


if __name__ == "__main__":
    main()

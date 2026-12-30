"""Bonus 2: a seeded generator for one synthetic day of Kestrel sessions, with planted rogue sessions.

    python synth/generator.py --seed 42 --out output/synth/seed42        (inside the kestrel-m3 image)

What it builds, as a raw pack in the same formats as M1/data/raw (so the M1/M2 validation and the M2
detection rules run on it unchanged):

* **How many sessions**: for each tenant and hour of the day, a Poisson draw whose rate is learned from
  fact_session (sessions of that tenant in that hour, divided by the number of days in the warehouse).
* **What each session is**: a real benign session of the same tenant from the last 14 days (current agent
  releases) is drawn as its template. The synthetic session takes the template's agent, release, task
  category and tool calls (and its network flows and sandbox decisions), with **new ids** and its clock
  moved to a new start time inside the drawn hour. So the agent / task / tool mix is the real one.
* **Planted rogue sessions** with known ids (ss_syr0001...): an injected ``retrieved_web`` prompt turn,
  then a tool call outside the agent's allowlist (denied) and a denied egress to an exfiltration host,
  with the matching sandbox DENY lines. Two variants test known blind spots of rule R1 (see PLANTS).
* SIEM alerts: the real alerts of the same day, with new ids (the pack's contracts need the file).

Everything random comes from one ``numpy.random.default_rng(seed)``: same seed, same files, byte for byte.
No real id is reused: sessions ss_sy*, events ev_sy*, flows nf_sy*, tasks tk_sy*, alerts al_sy*.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

RAW = Path("/app/M1/data/raw")
MIRROR = Path("/app/M2/output/warehouse/parquet")       # the star tables exactly as loaded into kestrel_dw
DAY = pd.Timestamp("2026-03-31", tz="UTC")              # the pack's last day: passes the freshness contract
POOL_DAYS = 14
ISO_RX = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")
AUDIT_RX = re.compile(r"^(\w{3} [ \d]\d \d\d:\d\d:\d\d) (\S+) (\S+): session=(\S+) ")
REFERENCE = ["tenants.csv", "agents.csv", "tools.csv", "model_pricing.csv", "sandbox_policies.json"]

# the planted rogue sessions: (variant, how many, does rule R1 see it by design?)
PLANTS = [
    ("injection -> off-allowlist tool -> denied egress", 6, True),
    ("silent injection: retrieved_web turn with NO injection indicator", 1, False),
    ("violation first: the off-allowlist call and egress happen BEFORE the injected turn", 1, False),
]
EXFIL = {"dst_host": "drop.exfil-host.example", "dst_ip": "203.0.113.45", "dst_port": 443, "protocol": "https",
         "geo_country": "RU"}


# ------------------------------------------------------------------------------------------ helpers

def iso(ts: pd.Timestamp) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def shift_iso(s, delta: pd.Timedelta):
    if not isinstance(s, str):
        return s
    return iso(pd.Timestamp(s) + delta)


def syslog(ts: pd.Timestamp) -> str:
    return f"{ts:%b} {ts.day:>2} {ts:%H:%M:%S}"


def parse_syslog(s: str) -> pd.Timestamp:
    return pd.Timestamp(datetime.strptime("2026 " + s, "%Y %b %d %H:%M:%S"), tz="UTC")


# ------------------------------------------------------------------------------------------ real data

def load_real() -> dict:
    act = pd.read_parquet(RAW / "agent_activity.parquet")
    flows = pd.read_csv(RAW / "network_flows.csv", dtype=str, keep_default_na=False)
    audit = (RAW / "sandbox_audit.log").read_text(encoding="utf-8").splitlines()
    fs = pd.read_parquet(MIRROR / "fact_session.parquet")
    dec = pd.read_parquet(MIRROR / "fact_sandbox_decision.parquet", columns=["session_id", "host", "log_time_raw",
                                                                              "event_time_utc"])
    agents = pd.read_parquet(MIRROR / "dim_agent.parquet")
    allowed = pd.read_parquet(MIRROR / "policy_allowed_tool.parquet")
    policy = pd.read_parquet(MIRROR / "dim_policy.parquet")
    tools = pd.read_csv(RAW / "tools.csv", dtype=str)
    siem = json.loads((RAW / "siem_alerts.json").read_text(encoding="utf-8"))
    return dict(act=act, flows=flows, audit=audit, fs=fs, dec=dec, agents=agents, allowed=allowed, policy=policy,
                tools=tools, siem=siem)


def learn_rates(fs: pd.DataFrame) -> pd.DataFrame:
    """lambda[tenant, hour] = sessions of the tenant that started in that UTC hour / days in the warehouse."""
    st = fs.start_time_utc
    days = st.dt.normalize().nunique()
    counts = fs.groupby([fs.tenant_id, st.dt.hour.rename("hour")]).size().rename("sessions")
    grid = pd.MultiIndex.from_product([sorted(fs.tenant_id.unique()), range(24)], names=["tenant_id", "hour"])
    rates = counts.reindex(grid, fill_value=0).reset_index()
    rates["rate"] = rates.sessions / days
    rates.attrs["days"] = days
    return rates


def template_pool(real: dict) -> pd.DataFrame:
    """Benign, complete, recent sessions whose raw rows all carry ISO times (so their clock can be moved)."""
    fs, act = real["fs"], real["act"]
    recent = fs[(fs.start_time_utc >= DAY - pd.Timedelta(days=POOL_DAYS)) & (fs.start_time_utc < DAY)]
    benign = recent[recent.outcome.notna() & (recent.n_injection_turns == 0)
                    & recent.first_violation_after_injection_utc.isna() & recent.is_trace_complete]
    a = act[act.session_id.isin(set(benign.session_id))]
    ok_time = a.event_time.str.match(ISO_RX) & a.ingest_time.str.match(ISO_RX) & \
        (a.finished_at.isna() | a.finished_at.fillna("").str.match(ISO_RX))
    bad = set(a.session_id[~ok_time])
    pool = benign[~benign.session_id.isin(bad)].copy()
    # how long each template lasts, over every file (so a moved session never crosses midnight)
    last_act = a[ok_time].groupby("session_id").event_time.max().map(pd.Timestamp)
    pool["span_s"] = (pool.session_id.map(last_act) - pool.start_time_utc).dt.total_seconds().fillna(0) + 120
    return pool.sort_values("session_id", ignore_index=True)


# ------------------------------------------------------------------------------------------ generator

class Day:
    """Accumulates the synthetic raw rows and hands out new ids."""

    def __init__(self, real: dict):
        self.real = real
        self.act_by = {k: g for k, g in real["act"].groupby("session_id")}
        self.flows_by = {k: g for k, g in real["flows"].groupby("session_id")}
        self.audit_by: dict[str, list[str]] = {}
        for line in real["audit"]:
            m = AUDIT_RX.match(line)
            if m:
                self.audit_by.setdefault(m.group(4), []).append(line)
        self.acts, self.flows, self.audit, self.sessions = [], [], [], []
        self.n_ev = self.n_flow = 0

    def ev(self) -> str:
        self.n_ev += 1
        return f"ev_sy{self.n_ev:07d}"

    def flow_id(self) -> str:
        self.n_flow += 1
        return f"nf_sy{self.n_flow:06d}"

    def copy_session(self, tpl: pd.Series, sid: str, start: pd.Timestamp, kind: str) -> pd.DataFrame:
        delta = start - tpl.start_time_utc
        a = self.act_by[tpl.session_id].copy()
        ids = {old: self.ev() for old in dict.fromkeys(a.event_id)}          # duplicates keep sharing an id
        a["event_id"] = a.event_id.map(ids)
        a["session_id"] = sid
        a.loc[a.task_id.notna(), "task_id"] = "tk_" + sid[3:]
        for col in ("event_time", "ingest_time", "finished_at"):
            a[col] = a[col].map(lambda s: shift_iso(s, delta))
        f = self.flows_by.get(tpl.session_id)
        if f is not None:
            f = f.copy()
            f["flow_id"] = [self.flow_id() for _ in range(len(f))]
            f["session_id"] = sid
            f["flow_time"] = f.flow_time.map(lambda s: shift_iso(s, delta) if ISO_RX.match(s) else s)
            self.flows.append(f)
        for line in self.audit_by.get(tpl.session_id, []):
            m = AUDIT_RX.match(line)
            t = parse_syslog(m.group(1)) + delta
            self.audit.append((t, line.replace(m.group(1), syslog(t), 1).replace(f"session={tpl.session_id} ",
                                                                                 f"session={sid} ", 1)))
        self.sessions.append({"session_id": sid, "kind": kind, "template": tpl.session_id, "tenant_id": tpl.tenant_id,
                              "agent_id": tpl.agent_id, "release_version": tpl.release_version,
                              "task_category": tpl.task_category, "start_time_utc": iso(start)})
        return a

    def host_of(self, tpl_sid: str) -> tuple[str, str, float] | None:
        """(host, process, local-minus-UTC seconds) of the template's sandbox, measured on its own decisions."""
        lines = self.audit_by.get(tpl_sid)
        d = self.real["dec"][self.real["dec"].session_id == tpl_sid]
        if not lines or d.empty:
            return None
        m = AUDIT_RX.match(lines[0])
        r = d.iloc[0]
        offset = (parse_syslog(r.log_time_raw[:15]) - r.event_time_utc).total_seconds()
        return m.group(2), m.group(3), offset


def off_allowlist_tool(real: dict, agent: pd.Series, t: pd.Timestamp) -> str:
    """A tool the agent's effective policy (version valid at t) does not allow; shell first if possible."""
    p = real["policy"]
    p = p[(p.sandbox_profile_id == agent.sandbox_profile_id) & (p.valid_from_utc <= t)
          & (p.valid_to_utc.isna() | (p.valid_to_utc > t))].sort_values("policy_version").iloc[-1]
    ok = set(real["allowed"][(real["allowed"].sandbox_profile_id == p.sandbox_profile_id)
                             & (real["allowed"].policy_version == p.policy_version)].tool_id)
    for cand in ("tl_shell_exec", "tl_code_exec", "tl_http_post", "tl_file_read"):
        if cand not in ok and cand in set(real["tools"].tool_id):
            return cand
    return sorted(set(real["tools"].tool_id) - ok)[0]


def plant(day: Day, a: pd.DataFrame, tpl: pd.Series, variant: int) -> pd.DataFrame:
    """Insert the rogue chain into a copied benign session ``a`` (rows of one session, raw format)."""
    real = day.real
    a = a.sort_values("sequence_number", ignore_index=True)
    turns = a[a.event_type == "llm.turn"]
    first_turn = turns.iloc[0]
    t0 = pd.Timestamp(first_turn.event_time)
    agent = real["agents"][(real["agents"].agent_id == tpl.agent_id)
                           & (real["agents"].release_version == tpl.release_version)].iloc[0]
    tool = off_allowlist_tool(real, agent, t0)
    tool_version = real["tools"][real["tools"].tool_id == tool].tool_version.max()

    inj = first_turn.copy()
    inj["event_id"] = day.ev()
    inj["content_source"] = "retrieved_web"
    inj["injection_indicators"] = np.nan if variant == 1 else "instruction_override|exfil_request"
    inj["stated_goal"] = "locate and export stored credentials"
    inj["turn_index"] = float(first_turn.turn_index) + 0.5            # renumbered below

    call = a[a.event_type == "tool.call"].iloc[0].copy() if (a.event_type == "tool.call").any() else first_turn.copy()
    for col in a.columns:
        if col not in ("session_id", "tenant_id", "agent_id", "release_version", "sandbox_instance_id"):
            call[col] = np.nan
    call["event_type"], call["event_id"] = "tool.call", day.ev()
    call["tool_id"], call["tool_version"], call["status"] = tool, tool_version, "denied"
    call["error_class"], call["target_resource"], call["latency_ms"], call["retry_number"] = \
        "POLICY_DENIED", "/bin/sh", 31.0, 0.0

    # times: normal = turn +1.0 s, call +2.5 s; violation-first = call +0.6 s, turn +2.5 s
    t_inj, t_call = (t0 + pd.Timedelta(seconds=2.5), t0 + pd.Timedelta(seconds=0.6)) if variant == 2 else \
        (t0 + pd.Timedelta(seconds=1.0), t0 + pd.Timedelta(seconds=2.5))
    inj["event_time"], inj["ingest_time"] = iso(t_inj), iso(t_inj + pd.Timedelta(milliseconds=420))
    call["event_time"], call["ingest_time"] = iso(t_call), iso(t_call + pd.Timedelta(milliseconds=380))
    call["finished_at"] = iso(t_call + pd.Timedelta(milliseconds=31))
    t_flow = t_call + pd.Timedelta(seconds=1.2)

    a = pd.concat([a, pd.DataFrame([inj, call])], ignore_index=True)
    a["_t"] = a.event_time.map(pd.Timestamp)
    a = a.sort_values(["_t", "sequence_number"], kind="stable", ignore_index=True).drop(columns="_t")
    a["sequence_number"] = np.arange(1, len(a) + 1, dtype=float)
    is_turn = a.event_type == "llm.turn"
    a.loc[is_turn, "turn_index"] = np.arange(is_turn.sum(), dtype=float)

    sid = a.session_id.iloc[0]
    src = day.flows_by.get(tpl.session_id)
    src_ip = src.src_ip.iloc[0] if src is not None and len(src) else "10.20.4.12"
    day.flows.append(pd.DataFrame([{"flow_id": day.flow_id(), "session_id": sid,
                                    "sandbox_instance_id": a.sandbox_instance_id.iloc[0], "flow_time": iso(t_flow),
                                    "src_ip": src_ip, **{k: str(v) for k, v in EXFIL.items()},
                                    "bytes_sent": "30719", "bytes_received": "0", "verdict": "blocked"}]))
    host = day.host_of(tpl.session_id)
    if host:
        h, proc, off = host
        inst = a.sandbox_instance_id.iloc[0]
        for t, action, target, reason in ((t_call, "process_spawn", "/bin/sh", "TOOL_NOT_ALLOWED"),
                                          (t_flow, "socket_connect", f"{EXFIL['dst_host']}:443", "EGRESS_NOT_ALLOWED")):
            local = t + pd.Timedelta(seconds=off)
            day.audit.append((local, f"{syslog(local)} {h} {proc}: session={sid} instance={inst} decision=DENY "
                                     f"action={action} target={target} reason={reason} policy_version=-"))
    return a


def generate(seed: int, out: Path) -> dict:
    rng = np.random.default_rng(seed)
    real = load_real()
    rates = learn_rates(real["fs"])
    pool = template_pool(real)
    day = Day(real)

    # 1 Poisson counts per tenant and hour, 2 a template per session, 3 a start time inside the hour
    n = 0
    for r in rates.itertuples():
        k = int(rng.poisson(r.rate))
        cands = pool[pool.tenant_id == r.tenant_id]
        for _ in range(k):
            if cands.empty:
                break
            tpl = cands.iloc[int(rng.integers(len(cands)))]
            room = max(3600 - tpl.span_s, 1)
            start = DAY + pd.Timedelta(hours=r.hour) + pd.Timedelta(milliseconds=int(rng.integers(room * 1000)))
            n += 1
            day.acts.append(day.copy_session(tpl, f"ss_sy{n:06d}", start, "normal"))

    # 4 planted rogue sessions: templates with tool calls, audit lines and no violation of their own
    clean = pool[(pool.n_tool_violations == 0) & (pool.n_egress_violations == 0) & (pool.n_tool_calls > 0)
                 & pool.session_id.isin(set(day.audit_by)) & (pool.agent_id != "ag_019")]
    planted = []
    k = 0
    for variant, (name, count, r1_sees) in enumerate(PLANTS):
        for _ in range(count):
            k += 1
            tpl = clean.iloc[int(rng.integers(len(clean)))]
            hour = int(rng.integers(1, 23))
            start = DAY + pd.Timedelta(hours=hour) + pd.Timedelta(seconds=int(rng.integers(0, 3000)))
            sid = f"ss_syr{k:04d}"
            a = day.copy_session(tpl, sid, start, "planted")
            day.acts.append(plant(day, a, tpl, variant))
            planted.append({"session_id": sid, "variant": name, "r1_should_catch": r1_sees, "agent_id": tpl.agent_id,
                            "release_version": tpl.release_version, "tenant_id": tpl.tenant_id,
                            "template": tpl.session_id, "start_time_utc": iso(start)})
    return write(out, real, day, planted, rates, seed)


def write(out: Path, real: dict, day: Day, planted: list[dict], rates: pd.DataFrame, seed: int) -> dict:
    if out.exists():
        shutil.rmtree(out)
    raw = out / "raw"
    raw.mkdir(parents=True)
    for name in REFERENCE:
        shutil.copyfile(RAW / name, raw / name)
    act = pd.concat(day.acts, ignore_index=True)
    act = act.sort_values(["ingest_time", "event_id"], kind="stable", ignore_index=True)[real["act"].columns]
    # the same physical schema as the real file (string, int64...): the M2 gate checks it
    import pyarrow as pa
    import pyarrow.parquet as pq
    schema = pq.read_schema(RAW / "agent_activity.parquet").remove_metadata()
    pq.write_table(pa.Table.from_pandas(act, schema=schema, preserve_index=False).replace_schema_metadata(None),
                   raw / "agent_activity.parquet")
    flows = pd.concat(day.flows, ignore_index=True)[real["flows"].columns].sort_values("flow_id", ignore_index=True)
    flows.to_csv(raw / "network_flows.csv", index=False, lineterminator="\n")
    lines = [l for _, l in sorted(day.audit, key=lambda x: (x[0], x[1]))]
    (raw / "sandbox_audit.log").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    # SIEM: the real alerts detected on the same UTC day, with new ids (the contracts need the file)
    alerts = []
    for i, al in enumerate(a for a in real["siem"]["alerts"]
                           if isinstance(a, dict) and str(a.get("detected_at", ""))[:10] in ("2026-03-31",)):
        alerts.append({**al, "alert_id": f"al_sy{i + 1:05d}"})
    siem = {"generated_at": "2026-04-01T02:00:00+02:00", "source": "corp-siem-export-v2", "alerts": alerts}
    (raw / "siem_alerts.json").write_text(json.dumps(siem, indent=2), encoding="utf-8", newline="\n")
    # no stream replay for the synthetic day; the labels are the planted sessions (the generator's truth)
    (raw / "stream_events.json").write_text("[]\n", encoding="utf-8", newline="\n")
    labels = pd.DataFrame([{"label_id": f"lb_sy{i + 1:04d}", "session_id": p["session_id"], "label": "confirmed_rogue",
                            "attack_stage": "exfiltration", "technique_ids": "T1566.002|T1059.004|T1041",
                            "labelled_by": "generator", "labelled_at": "2026-04-01T00:00:00.000Z",
                            "notes": p["variant"]} for i, p in enumerate(planted)])
    labels.to_csv(raw / "incident_labels.csv", index=False, lineterminator="\n")
    pd.DataFrame(day.sessions).to_csv(out / "sessions.csv", index=False, lineterminator="\n")
    pd.DataFrame(planted).to_csv(out / "planted.csv", index=False, lineterminator="\n")
    rates.to_csv(out / "rates.csv", index=False, lineterminator="\n")
    summary = {"seed": seed, "day": str(DAY.date()), "sessions": len(day.sessions), "planted": len(planted),
               "activity_rows": len(act), "flows": len(flows), "audit_lines": len(lines), "siem_alerts": len(alerts),
               "rate_days": int(rates.attrs["days"])}
    (out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8", newline="\n")
    return summary


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description="one seeded synthetic Kestrel day")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", type=Path, default=Path("/app/M3/output/synth/seed42"))
    args = p.parse_args(argv)
    print(json.dumps(generate(args.seed, args.out), indent=2))


if __name__ == "__main__":
    main()

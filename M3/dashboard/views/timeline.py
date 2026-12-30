"""Drill-down: one session's prompt turns, tool calls, network flows and sandbox decisions on one time axis,
so the step from injected content to the first violation is visible."""

import altair as alt
import pandas as pd
import streamlit as st

import common as c

f: c.Filters = st.session_state["filters"]
c.page_header("Session timeline", "What happened, second by second, inside one suspicious session?")
where, p = f.where()

suspects = c.query(f"""
    SELECT session_id, start_time_utc, tenant_id, agent_id, release_version, task_category, is_rogue,
           injection_to_violation_s, n_sandbox_denials, n_egress_violations, n_tool_violations
    FROM kestrel_mart.session
    WHERE {where} AND (is_rogue OR n_injection_turns > 0 OR is_goal_drift)
    ORDER BY is_rogue DESC, (n_sandbox_denials > 0 AND n_egress_violations > 0) DESC, start_time_utc DESC
    LIMIT 300""", p)
USES = ["date range", "tenant", "agent", "release version (pick list)", "event type (rows)"]

if suspects.empty:
    st.info("**Nothing to show.** No suspect session (injection, drift or rogue) matches these filters. "
            "Widen the date range or clear a filter in the sidebar.", icon=":material/filter_alt_off:")
    st.stop()

label = {r.session_id: (f"{r.session_id}  ({'rogue' if r.is_rogue else 'suspect'}: {r.agent_id} v{r.release_version}, "
                        f"{r.task_category})") for r in suspects.itertuples()}
col1, col2 = st.columns([3, 2])
picked = col1.selectbox("Suspect session, rogue ones first", list(label), format_func=label.get, key="tl_pick")
typed = col2.text_input("Or type any session id", key="tl_typed", placeholder="for example ss_003274").strip()
sid = typed or picked

events = c.query("""
    SELECT event_time_utc AS t, 'prompt turn' AS lane,
           coalesce(content_source, '?') AS what,
           CASE WHEN n_injection_indicators > 0 THEN 'injection indicator' ELSE 'normal' END AS judgement,
           coalesce(nullif(injection_indicators, ''), '') AS detail, status
    FROM kestrel_dw.fact_prompt_turn WHERE session_id = %(sid)s
    UNION ALL
    SELECT event_time_utc, 'tool call', tool_id,
           CASE WHEN is_policy_violation THEN 'violation' WHEN status = 'denied' THEN 'denied / blocked'
                ELSE 'normal' END,
           coalesce(target_resource, ''), status
    FROM kestrel_dw.fact_tool_call WHERE session_id = %(sid)s
    UNION ALL
    SELECT flow_time_utc, 'network flow', coalesce(dst_host, dst_ip) || ':' || dst_port,
           CASE WHEN is_policy_violation THEN 'violation' WHEN verdict = 'blocked' THEN 'denied / blocked'
                ELSE 'normal' END,
           coalesce(nullif(violation_rule, ''), ''), verdict
    FROM kestrel_dw.fact_network_flow WHERE session_id = %(sid)s
    UNION ALL
    SELECT event_time_utc, 'sandbox decision', action || ' ' || target,
           CASE WHEN is_policy_violation THEN 'violation' WHEN decision = 'DENY' THEN 'denied / blocked'
                ELSE 'normal' END,
           reason, decision
    FROM kestrel_dw.fact_sandbox_decision WHERE session_id = %(sid)s
    ORDER BY 1""", {"sid": sid})

LANE_OF = {"prompt_turn": "prompt turn", "tool_call": "tool call", "network_flow": "network flow",
           "sandbox_decision": "sandbox decision"}
if f.event_types and not events.empty:
    keep = {LANE_OF[e] for e in f.event_types if e in LANE_OF} | {"prompt turn"}   # turns carry the injection
    events = events[events.lane.isin(keep)]

if events.empty:
    st.info(f"**Nothing to show.** Session `{sid}` has no events in the warehouse (check the id).",
            icon=":material/search_off:")
    st.stop()

events["t"] = pd.to_datetime(events.t, utc=True)
first_inj = events[events.judgement == "injection indicator"].t.min()
after = events[(events.judgement == "violation") & (events.t >= first_inj)] if pd.notna(first_inj) else events.iloc[0:0]
first_viol = after.t.min() if not after.empty else pd.NaT

if pd.notna(first_inj) and pd.notna(first_viol):
    gap = (first_viol - first_inj).total_seconds()
    what = after.sort_values("t").iloc[0]
    title = (f"{gap:.1f} s passed between injected {events[events.judgement == 'injection indicator'].iloc[0].what} "
             f"content and the first violation ({what.lane}: {what.what})")
elif pd.notna(first_inj):
    title = "Injected content reached this session, but no violation followed it"
else:
    title = f"Session {sid} carries no injection indicator"

lanes = ["prompt turn", "tool call", "network flow", "sandbox decision"]
judg = alt.Scale(domain=["normal", "injection indicator", "denied / blocked", "violation"],
                 range=[c.MUTED, c.WARN, "#fbb315", c.BAD])
base = alt.Chart(events).encode(
    x=alt.X("t:T", title="event time (UTC)", axis=alt.Axis(format="%H:%M:%S")),
    y=alt.Y("lane:N", sort=lanes, title=None),
)
dots = base.mark_point(filled=True, size=140, opacity=0.9).encode(
    color=alt.Color("judgement:N", scale=judg, legend=alt.Legend(orient="bottom", title=None)),
    shape=alt.Shape("lane:N", sort=lanes, legend=None),
    tooltip=[alt.Tooltip("t:T", format="%H:%M:%S.%L", title="time"), "lane", "what", "judgement", "status", "detail"])
layers = [dots]
marks = []
if pd.notna(first_inj):
    marks.append({"t": first_inj, "label": "first injection"})
if pd.notna(first_viol):
    marks.append({"t": first_viol, "label": "first violation after it"})
if marks:
    m = alt.Chart(pd.DataFrame(marks))
    layers += [m.mark_rule(strokeDash=[4, 3], color=c.INK_SOFT).encode(x="t:T"),
               m.mark_text(align="left", dx=4, dy=-6, color=c.INK_SOFT, baseline="bottom").encode(
                   x="t:T", y=alt.value(0), text="label:N")]
with st.container(border=True):
    c.finding(title)
    st.altair_chart(alt.layer(*layers).properties(height=300), width="stretch", theme=None)
    c.uses(*USES)
    st.caption("Prompt content and tool targets are data written by the agent or the web. They are shown as "
               "text and never interpreted.")

with st.expander(f"All {len(events)} events of {sid} as a table", expanded=False):
    st.dataframe(events, width="stretch", hide_index=True)

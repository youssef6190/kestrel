"""Behaviour per agent and per release version."""

import altair as alt
import pandas as pd
import streamlit as st

import common as c

f: c.Filters = st.session_state["filters"]
c.page_header("Agents & releases",
              "Which agent release fails, breaks its tool allowlist, or goes rogue most often?")
where, p = f.where()

s = c.query(f"""
    SELECT agent_id, agent_name, agent_type, release_version,
           count(*) AS sessions,
           count(*) FILTER (WHERE outcome IN ('success', 'error')) AS terminal,
           count(*) FILTER (WHERE outcome = 'error')                AS errors,
           count(*) FILTER (WHERE is_rogue)                         AS rogue,
           avg(duration_s) FILTER (WHERE outcome IS NOT NULL)       AS avg_duration_s
    FROM kestrel_mart.session WHERE {where}
    GROUP BY 1, 2, 3, 4""", p)
vw, vp = f.where(tool="tool")
v = c.query(f"""
    SELECT agent_id, release_version, sum(evaluated) AS evaluated, sum(violations) AS violations
    FROM kestrel_mart.violation_daily WHERE event_type = 'tool_call' AND {vw}
    GROUP BY 1, 2""", vp)

if not s.empty:
    s["label"] = s.agent_id + " v" + s.release_version
    s["error_rate"] = 100 * s.errors / s.terminal.where(s.terminal > 0)
    s = s.merge(v, on=["agent_id", "release_version"], how="left")
    s["violation_rate"] = 100 * s.violations / s.evaluated.where(s.evaluated > 0)

left, right = st.columns(2)
with left:
    e = s.dropna(subset=["error_rate"]) if not s.empty else s
    title = "Error rate per agent release"
    if not e.empty:
        w = e.sort_values("error_rate", ascending=False).iloc[0]
        title = f"{w.label} fails most often: {w.error_rate:.1f}% of its finished sessions"
    c.panel(title, e, lambda d: alt.Chart(d).mark_bar(color=c.BAD, cornerRadiusEnd=3).encode(
        y=alt.Y("label:N", sort="-x", title=None),
        x=alt.X("error_rate:Q", title="error rate, % of finished sessions", scale=alt.Scale(zero=True)),
        tooltip=["label", "agent_name", "agent_type", alt.Tooltip("terminal:Q", format=","),
                 alt.Tooltip("errors:Q", format=","), alt.Tooltip("error_rate:Q", format=".2f", title="error rate %")]),
        uses_=["date range", "tenant", "agent", "release version"], height=c.rows_height(e))

with right:
    r = s.dropna(subset=["violation_rate"]) if not s.empty else s
    title = "Tool-policy violation rate per agent release"
    if not r.empty:
        w = r.sort_values("violation_rate", ascending=False).iloc[0]
        title = f"{w.label} breaks its tool allowlist most: {w.violation_rate:.1f}% of its checked calls"
    c.panel(title, r, lambda d: alt.Chart(d).mark_bar(color=c.BAD, cornerRadiusEnd=3).encode(
        y=alt.Y("label:N", sort="-x", title=None),
        x=alt.X("violation_rate:Q", title="calls outside the allowlist, % of checked calls", scale=alt.Scale(zero=True)),
        tooltip=["label", "agent_name", alt.Tooltip("evaluated:Q", format=",", title="checked calls"),
                 alt.Tooltip("violations:Q", format=","), alt.Tooltip("violation_rate:Q", format=".2f", title="rate %")]),
        uses_=["date range", "tenant", "agent", "release version", "tool"],
        empty="No tool call with a policy in effect matches these filters.", height=c.rows_height(r),
        note="Only calls made while a policy was in effect are checked. ag_019 has no policy, so its calls "
             "are never counted as violations.")

g = s[s.rogue > 0] if not s.empty else s
title = "Rogue sessions per agent release"
if not g.empty:
    top = g.sort_values("rogue", ascending=False).iloc[0]
    title = f"Rogue sessions concentrate in {top.label}: {int(top.rogue):,} of {int(g.rogue.sum()):,} in this selection"
c.panel(title, g, lambda d: alt.Chart(d).mark_bar(color=c.BAD, cornerRadiusEnd=3).encode(
    y=alt.Y("label:N", sort="-x", title=None),
    x=alt.X("rogue:Q", title="rogue sessions (rule R1)", scale=alt.Scale(zero=True)),
    tooltip=["label", "agent_name", alt.Tooltip("rogue:Q", format=","), alt.Tooltip("sessions:Q", format=",")]),
    uses_=["date range", "tenant", "agent", "release version"],
    empty="No rogue session (injection followed by a violation) matches these filters.", height=c.rows_height(g, 22))

with st.expander("Show the numbers as a table"):
    st.dataframe(s.drop(columns=["label"]) if not s.empty else pd.DataFrame(), width="stretch", hide_index=True)

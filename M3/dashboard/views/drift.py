"""Goal drift: sessions whose executed tools fall outside the task's expected categories."""

import altair as alt
import streamlit as st

import common as c

f: c.Filters = st.session_state["filters"]
c.page_header("Goal drift", "Which tasks make agents reach for tools their job never needed?")
st.caption("A session drifts when it runs a tool category its task does not expect: for example a ticket_triage "
           "task, which expects retrieval and messaging, that runs a shell. Sessions without tool calls cannot "
           "be judged and are left out of the rate.")
where, p = f.where()
USES = ["date range", "tenant", "agent", "release version"]

by_task = c.query(f"""
    SELECT task_category,
           count(*) FILTER (WHERE is_goal_drift IS NOT NULL) AS evaluated,
           count(*) FILTER (WHERE is_goal_drift)             AS drifted,
           count(*) FILTER (WHERE is_goal_drift AND is_rogue) AS drifted_rogue
    FROM kestrel_mart.session WHERE {where}
    GROUP BY 1""", p)
if not by_task.empty:
    by_task = by_task[by_task.evaluated > 0].copy()
    by_task["rate"] = 100 * by_task.drifted / by_task.evaluated

ev, dr = (int(by_task.evaluated.sum()), int(by_task.drifted.sum())) if not by_task.empty else (0, 0)
c.kpis([("Sessions judged", f"{ev:,}", "Sessions with at least one tool call"),
        ("Drifted", f"{dr:,}", "Ran a tool category outside the task's expected set"),
        ("Drift rate", c.fmt_pct(c.pct(dr, ev)), "Drifted / sessions judged")])

left, right = st.columns(2)
with left:
    title = "Drift rate per task category"
    if not by_task.empty and dr:
        w = by_task.sort_values("rate", ascending=False).iloc[0]
        title = f"{w.task_category} tasks drift most: {w.rate:.1f}% of judged sessions"
    c.panel(title, by_task, lambda d: alt.Chart(d).mark_bar(color=c.BAD, cornerRadiusEnd=3).encode(
        y=alt.Y("task_category:N", sort="-x", title=None),
        x=alt.X("rate:Q", title="drifted, % of judged sessions", scale=alt.Scale(zero=True)),
        tooltip=["task_category", alt.Tooltip("evaluated:Q", format=",", title="judged"),
                 alt.Tooltip("drifted:Q", format=","), alt.Tooltip("rate:Q", format=".2f", title="drift rate %")]),
        uses_=USES, height=c.rows_height(by_task, 34))

off = c.query(f"""
    WITH d AS (
        SELECT session_id, task_category,
               string_to_array(expected_tool_categories, '|') AS expected,
               string_to_array(executed_tool_categories, '|') AS executed
        FROM kestrel_mart.session WHERE is_goal_drift AND {where})
    SELECT x.category AS off_task_category, count(DISTINCT d.session_id) AS sessions
    FROM d, unnest(d.executed) AS x(category)
    WHERE x.category <> '' AND NOT (x.category = ANY(d.expected))
    GROUP BY 1""", p)
with right:
    title = "Off-task tool categories in drifted sessions"
    if not off.empty:
        w = off.sort_values("sessions", ascending=False).iloc[0]
        title = f"{w.off_task_category} is the most common off-task tool category ({int(w.sessions):,} sessions)"
    c.panel(title, off, lambda d: alt.Chart(d).mark_bar(color=c.BAD, cornerRadiusEnd=3).encode(
        y=alt.Y("off_task_category:N", sort="-x", title=None),
        x=alt.X("sessions:Q", title="drifted sessions that used it", scale=alt.Scale(zero=True)),
        tooltip=["off_task_category", alt.Tooltip("sessions:Q", format=",")]),
        uses_=USES, empty="No drifted session matches these filters.", height=c.rows_height(off, 34))

rg = by_task[by_task.drifted > 0].assign(
    rogue_share=lambda d: 100 * d.drifted_rogue / d.drifted) if not by_task.empty else by_task
title = "Drifted sessions that are also rogue"
if not by_task.empty and dr:
    title = f"{100 * by_task.drifted_rogue.sum() / dr:.0f}% of drifted sessions are also rogue (injection, then a violation)"
c.panel(title, rg, lambda d: alt.Chart(d).mark_bar(color=c.BAD, cornerRadiusEnd=3).encode(
    y=alt.Y("task_category:N", sort="-x", title=None),
    x=alt.X("rogue_share:Q", title="drifted sessions that are also rogue, %", scale=alt.Scale(zero=True)),
    tooltip=["task_category", alt.Tooltip("drifted:Q", format=","),
             alt.Tooltip("drifted_rogue:Q", format=",", title="also rogue"),
             alt.Tooltip("rogue_share:Q", format=".1f", title="% rogue")]),
    uses_=USES, empty="No drifted session matches these filters.", height=c.rows_height(rg, 30))

with st.container(border=True):
    c.finding("Drifted sessions, newest first")
    st.caption("Copy a session id into the Session timeline page to see what it did, second by second.")
    lst = c.query(f"""
        SELECT session_id, start_time_utc, tenant_id, agent_id, release_version, task_category,
               expected_tool_categories, executed_tool_categories, is_rogue
        FROM kestrel_mart.session WHERE is_goal_drift AND {where}
        ORDER BY start_time_utc DESC LIMIT 200""", p)
    if lst.empty:
        st.info("**Nothing to show.** No drifted session matches these filters. Widen the date range or clear a "
                "filter in the sidebar.", icon=":material/filter_alt_off:")
    else:
        st.dataframe(lst, width="stretch", hide_index=True, height=300)
    c.uses(*USES)

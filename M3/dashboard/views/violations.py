"""Policy and egress violations over time."""

import altair as alt
import streamlit as st

import common as c

f: c.Filters = st.session_state["filters"]
c.page_header("Violations over time", "When do agents break their sandbox policy, and is it getting worse?")
where, p = f.where(tool="tool", event_type="event_type", verdict="verdict")
USES = ["date range", "tenant", "agent", "release version", "tool (tool calls only)", "event type", "verdict"]

LABEL = {"tool_call": "tool call outside allowlist", "network_flow": "egress violation",
         "sandbox_decision": "sandbox policy violation"}

daily = c.query(f"""
    SELECT day, event_type, sum(events) AS events, sum(evaluated) AS evaluated, sum(violations) AS violations
    FROM kestrel_mart.violation_daily WHERE {where}
    GROUP BY 1, 2 ORDER BY 1, 2""", p)
if not daily.empty:
    daily["kind"] = daily.event_type.map(LABEL)
    daily["rate"] = 100 * daily.violations / daily.evaluated.where(daily.evaluated > 0)

tot = daily.groupby("kind").violations.sum().sort_values(ascending=False) if not daily.empty else None
c.kpis([(name.capitalize() + "s", f"{int(tot.get(name, 0)) if tot is not None else 0:,}", None)
        for name in LABEL.values()])

colors = alt.Scale(domain=list(LABEL.values()), range=c.SERIES)

title = "Violations per day"
if tot is not None and tot.sum() > 0:
    peak = daily.groupby("day").violations.sum()
    title = (f"{tot.index[0].capitalize()}s are the most common ({int(tot.iloc[0]):,}); "
             f"the worst day was {peak.idxmax().day} {peak.idxmax():%b} with {int(peak.max()):,} violations")
c.panel(title, daily[daily.violations > 0] if not daily.empty else daily,
        lambda d: alt.Chart(d).mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=26)).encode(
            x=alt.X("day:T", title="day (UTC)"),
            y=alt.Y("violations:Q", title="violations per day", scale=alt.Scale(zero=True)),
            color=alt.Color("kind:N", scale=colors, legend=alt.Legend(orient="top", title=None)),
            tooltip=[alt.Tooltip("day:T", format="%a %d %b"), "kind", alt.Tooltip("violations:Q", format=","),
                     alt.Tooltip("evaluated:Q", format=",", title="checked events")]),
        uses_=USES, empty="No violation matches these filters.", height=330)

r = daily.dropna(subset=["rate"]) if not daily.empty else daily
title = "Violation rate per day"
if not r.empty:
    avg = r.groupby("kind").apply(lambda g: 100 * g.violations.sum() / g.evaluated.sum(), include_groups=False)
    top = r[r.kind == avg.idxmax()].sort_values("day")
    days = top.day.drop_duplicates()
    rate = lambda g: 100 * g.violations.sum() / max(g.evaluated.sum(), 1)  # noqa: E731
    title = (f"{avg.idxmax().capitalize()}s have the highest rate, {avg.max():.1f}% of checked events: "
             f"{rate(top[top.day.isin(days.head(7))]):.1f}% in the first week shown, "
             f"{rate(top[top.day.isin(days.tail(7))]):.1f}% in the last")
c.panel(title, r, lambda d: alt.Chart(d).mark_line(strokeWidth=2).encode(
    x=alt.X("day:T", title="day (UTC)"),
    y=alt.Y("rate:Q", title="violations, % of checked events", scale=alt.Scale(zero=True)),
    color=alt.Color("kind:N", scale=colors, legend=alt.Legend(orient="top", title=None)),
    tooltip=[alt.Tooltip("day:T", format="%a %d %b"), "kind", alt.Tooltip("rate:Q", format=".2f", title="rate %")]),
    uses_=USES, empty="No checked event matches these filters.", height=250,
    note="Only events with a policy in effect at their time are checked; the others are left out of the rate, "
         "never counted as violations.")

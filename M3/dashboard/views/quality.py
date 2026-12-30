"""Data quality: rejects by reason, late events, correlation coverage, and the last stream replay."""

import altair as alt
import streamlit as st

import common as c

f: c.Filters = st.session_state["filters"]
c.page_header("Data quality & stream",
              "How much input did we refuse, how late does it arrive, and how did the last stream replay go?")

rej = c.query("SELECT channel, source_file, reason, records FROM kestrel_mart.rejects")
recv = c.query("""SELECT channel, source_file, records FROM kestrel_dw.data_quality_metrics
                  WHERE metric = 'received' AND code = 'ALL'""")
where, p = f.where()
late = c.query(f"""SELECT day, sum(events) AS events, sum(late_events) AS late
                   FROM kestrel_mart.late_daily WHERE {where} GROUP BY 1 ORDER BY 1""", p)
total_recv = int(recv.records.sum()) if not recv.empty else 0
total_rej = int(rej.records.sum()) if not rej.empty else 0
overall_late = (100 * late.late.sum() / max(late.events.sum(), 1)) if not late.empty else None

c.kpis([("Records received", f"{total_recv:,}", "All four batch event files plus the stream replay"),
        ("Rejected", f"{total_rej:,}", "Each refused record has exactly one reason"),
        ("Rejected rate", c.fmt_pct(c.pct(total_rej, total_recv)), None),
        ("Late events", c.fmt_pct(overall_late), "Prompt turns and tool calls ingested more than 10 s after they happened")])

# --- rejects -------------------------------------------------------------------------------------
by_reason = rej.groupby("reason", as_index=False).records.sum() if not rej.empty else rej
title = "Rejected records by reason"
if not by_reason.empty:
    w = by_reason.sort_values("records", ascending=False).iloc[0]
    title = f"{w.reason} is the main reason we refuse input: {int(w.records):,} of {total_rej:,} records"
c.panel(title, rej, lambda d: alt.Chart(d).mark_bar(cornerRadiusEnd=3).encode(
    y=alt.Y("reason:N", sort="-x", title=None),
    x=alt.X("sum(records):Q", title="rejected records", stack="zero", scale=alt.Scale(zero=True)),
    color=alt.Color("channel:N", scale=alt.Scale(domain=["batch", "stream"], range=c.SERIES[:2]),
                    legend=alt.Legend(orient="top", title="channel")),
    tooltip=["reason", "channel", "source_file", alt.Tooltip("records:Q", format=",")]),
    uses_=["none: rejected records have no trusted time or tenant, which is often why they were rejected"],
    height=c.rows_height(by_reason, 34))

left, right = st.columns(2)

# --- late events ---------------------------------------------------------------------------------
with left:
    title = "Late events per day"
    if not late.empty:
        late["rate"] = 100 * late.late / late.events.where(late.events > 0)
        worst = late.loc[late.rate.idxmax(), "day"]
        title = (f"{overall_late:.2f}% of events arrive more than 10 s late; "
                 f"the worst day is {worst.day} {worst:%b} ({late.rate.max():.2f}%)")
    c.panel(title, late, lambda d: alt.Chart(d).mark_line(color=c.WARN, strokeWidth=2).encode(
        x=alt.X("day:T", title="day (UTC)"),
        y=alt.Y("rate:Q", title="late, % of prompt turns and tool calls", scale=alt.Scale(zero=True)),
        tooltip=[alt.Tooltip("day:T", format="%a %d %b"), alt.Tooltip("late:Q", format=","),
                 alt.Tooltip("events:Q", format=","), alt.Tooltip("rate:Q", format=".2f", title="late %")]),
        uses_=["date range", "tenant", "agent", "release version"], height=270)

# --- correlation coverage --------------------------------------------------------------------------
with right:
    cw, cp = f.where(tenant=None, agent=None, version=None)
    corr = c.query(f"""SELECT source_system, linked_to_session, sum(alerts) AS alerts
                       FROM kestrel_mart.correlation_daily WHERE {cw} GROUP BY 1, 2""", cp)
    title = "SIEM alerts linked to a session"
    if not corr.empty:
        corr["link"] = corr.linked_to_session.map({True: "linked to a session", False: "no session found"})
        cov = 100 * corr[corr.linked_to_session].alerts.sum() / corr.alerts.sum()
        per = corr.groupby("source_system").apply(
            lambda g: 100 * g[g.linked_to_session].alerts.sum() / g.alerts.sum(), include_groups=False)
        title = f"{cov:.1f}% of SIEM alerts link to a session; {per.idxmin()} links least ({per.min():.1f}%)"
    c.panel(title, corr, lambda d: alt.Chart(d).mark_bar(cornerRadiusEnd=3).encode(
        y=alt.Y("source_system:N", title=None),
        x=alt.X("sum(alerts):Q", title="SIEM alerts", stack="zero", scale=alt.Scale(zero=True)),
        color=alt.Color("link:N", scale=alt.Scale(domain=["linked to a session", "no session found"],
                                                  range=[c.GOOD, c.MUTED]),
                        legend=alt.Legend(orient="top", title=None)),
        tooltip=["source_system", "link", alt.Tooltip("sum(alerts):Q", format=",")]),
        uses_=["date range (alerts carry no tenant until they are linked)"], height=270)

# --- last stream replay ----------------------------------------------------------------------------
st.subheader("Last stream replay", anchor=False)
rep = c.query("SELECT line_bucket, outcome, reason, messages FROM kestrel_mart.stream_replay")
acc = int(rep[rep.outcome == "accepted"].messages.sum()) if not rep.empty else 0
rj = int(rep[rep.outcome == "rejected"].messages.sum()) if not rep.empty else 0
c.kpis([("Messages replayed", f"{acc + rj:,}", None), ("Accepted", f"{acc:,}", None),
        ("Rejected", f"{rj:,}", "One reason each; they are in fact_rejected_record with channel stream")])

title = "Accepted and rejected messages along the replay"
if not rep.empty:
    title = (f"The replay accepted {100 * acc / max(acc + rj, 1):.1f}% of {acc + rj:,} messages, "
             f"and rejects arrive throughout the file, not in one burst")
c.panel(title, rep, lambda d: alt.Chart(d).mark_bar().encode(
    x=alt.X("line_bucket:Q", bin=alt.Bin(step=5000), title="position in stream_events.json (source line)"),
    y=alt.Y("sum(messages):Q", title="messages", stack="zero", scale=alt.Scale(zero=True)),
    color=alt.Color("outcome:N", scale=alt.Scale(domain=["accepted", "rejected"], range=[c.GOOD, c.BAD]),
                    legend=alt.Legend(orient="top", title=None)),
    tooltip=["outcome", alt.Tooltip("sum(messages):Q", format=",")]),
    uses_=["none: this panel is the whole last replay"], empty="No stream replay has been consumed yet.", height=230)

rr = rep[rep.outcome == "rejected"].groupby("reason", as_index=False).messages.sum() if not rep.empty else rep
title = "Why stream messages were rejected"
if not rr.empty:
    w = rr.sort_values("messages", ascending=False).iloc[0]
    title = f"{w.reason} rejected the most stream messages ({int(w.messages):,} of {rj:,})"
c.panel(title, rr, lambda d: alt.Chart(d).mark_bar(color=c.BAD, cornerRadiusEnd=3).encode(
    y=alt.Y("reason:N", sort="-x", title=None),
    x=alt.X("messages:Q", title="rejected stream messages", scale=alt.Scale(zero=True)),
    tooltip=["reason", alt.Tooltip("messages:Q", format=",")]),
    uses_=["none: this panel is the whole last replay"], empty="The last replay rejected nothing.",
    height=c.rows_height(rr, 28))

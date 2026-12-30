"""Fleet overview: sessions, success and error, duration, tokens and cost per tenant."""

import altair as alt
import streamlit as st

import common as c

f: c.Filters = st.session_state["filters"]
c.page_header("Fleet overview", "Which tenants run the most sessions, fail the most, and spend the most?")
where, p = f.where()
USES = ["date range", "tenant", "agent", "release version"]

per_tenant = c.query(f"""
    SELECT tenant_id, tenant_name,
           count(*)                                              AS sessions,
           count(*) FILTER (WHERE outcome = 'success')           AS success,
           count(*) FILTER (WHERE outcome = 'error')             AS error,
           count(*) FILTER (WHERE outcome IS NULL)               AS not_finished,
           count(*) FILTER (WHERE is_rogue)                      AS rogue,
           percentile_cont(0.5)  WITHIN GROUP (ORDER BY duration_s) FILTER (WHERE outcome IS NOT NULL) AS p50_s,
           percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_s) FILTER (WHERE outcome IS NOT NULL) AS p95_s,
           coalesce(sum(tokens_in), 0)                           AS tokens_in,
           coalesce(sum(tokens_out), 0)                          AS tokens_out,
           coalesce(sum(cost_usd), 0)::float                     AS cost_usd
    FROM kestrel_mart.session WHERE {where}
    GROUP BY 1, 2 ORDER BY sessions DESC""", p)

# --- headline numbers --------------------------------------------------------------------------
if per_tenant.empty:
    c.kpis([("Sessions", "0", None), ("Success rate", "–", None), ("Error rate", "–", None),
            ("Rogue sessions", "0", None), ("Cost", "–", None)])
else:
    tot = per_tenant.sum(numeric_only=True)
    terminal = tot.success + tot.error
    c.kpis([
        ("Sessions", f"{int(tot.sessions):,}", None),
        ("Success rate", c.fmt_pct(c.pct(tot.success, terminal)), "Terminal sessions only (success + error)"),
        ("Error rate", c.fmt_pct(c.pct(tot.error, terminal)), "Terminal sessions only (success + error)"),
        ("Rogue sessions", f"{int(tot.rogue):,}",
         "Rule R1: an injection-carrying prompt turn, then a tool or egress violation at or after it"),
        ("Cost", f"${tot.cost_usd:,.2f}", "Priced models only (nano has no price list)"),
    ])

# --- 1 sessions and outcome per tenant ---------------------------------------------------------
title = "Sessions and outcomes per tenant"
if not per_tenant.empty:
    top = per_tenant.iloc[0]
    er = per_tenant.assign(rate=100 * per_tenant.error / (per_tenant.success + per_tenant.error).where(lambda s: s > 0))
    worst = er.sort_values("rate", ascending=False).iloc[0]
    title = (f"{top.tenant_name} runs the most sessions ({int(top.sessions):,}); "
             f"{worst.tenant_name} fails most often ({worst.rate:.1f}% of its finished sessions)")
long = per_tenant.melt(id_vars=["tenant_name"], value_vars=["success", "error", "not_finished"],
                       var_name="outcome", value_name="n").replace({"not_finished": "not finished"})
c.panel(title, long[long.n > 0] if not long.empty else long,
        lambda d: alt.Chart(d).mark_bar(cornerRadiusEnd=3).encode(
            y=alt.Y("tenant_name:N", sort="-x", title=None),
            x=alt.X("sum(n):Q", title="sessions", stack="zero", scale=alt.Scale(zero=True)),
            color=alt.Color("outcome:N", scale=c.OUTCOME_COLORS, legend=alt.Legend(orient="top", title=None)),
            order=alt.Order("outcome:N", sort="descending"),
            tooltip=["tenant_name", "outcome", alt.Tooltip("sum(n):Q", title="sessions", format=",")]),
        uses_=USES, height=230)

left, right = st.columns(2)

# --- 2 duration per tenant ---------------------------------------------------------------------
with left:
    d = per_tenant.dropna(subset=["p50_s"])
    title = "Session duration per tenant"
    if not d.empty:
        slow = d.sort_values("p95_s", ascending=False).iloc[0]
        title = f"{slow.tenant_name} has the slowest tail: 95% of its sessions end within {slow.p95_s:.0f} s"
    dur = d.melt(id_vars=["tenant_name"], value_vars=["p50_s", "p95_s"], var_name="percentile", value_name="s")
    dur["percentile"] = dur.percentile.map({"p50_s": "median (p50)", "p95_s": "p95"})
    c.panel(title, dur, lambda x: alt.Chart(x).mark_bar(cornerRadiusEnd=3).encode(
        y=alt.Y("tenant_name:N", title=None, sort=alt.EncodingSortField("s", op="max", order="descending")),
        x=alt.X("s:Q", title="seconds (finished sessions)", scale=alt.Scale(zero=True)),
        yOffset="percentile:N",
        color=alt.Color("percentile:N", scale=alt.Scale(range=c.SERIES[:2]), legend=alt.Legend(orient="top", title=None)),
        tooltip=["tenant_name", "percentile", alt.Tooltip("s:Q", format=".1f", title="seconds")]),
        uses_=USES, empty="No finished session matches these filters.", height=300)

# --- 3 tokens per tenant -----------------------------------------------------------------------
with right:
    title = "Tokens per tenant"
    if not per_tenant.empty:
        tk = per_tenant.assign(tokens=per_tenant.tokens_in + per_tenant.tokens_out).sort_values("tokens", ascending=False)
        title = f"{tk.tenant_name.iloc[0]} uses {100 * tk.tokens.iloc[0] / max(tk.tokens.sum(), 1):.0f}% of all tokens"
    toks = per_tenant.melt(id_vars=["tenant_name"], value_vars=["tokens_in", "tokens_out"],
                           var_name="direction", value_name="tokens")
    toks["direction"] = toks.direction.map({"tokens_in": "input", "tokens_out": "output"})
    c.panel(title, toks, lambda x: alt.Chart(x).mark_bar(cornerRadiusEnd=3).encode(
        y=alt.Y("tenant_name:N", sort="-x", title=None),
        x=alt.X("sum(tokens):Q", title="tokens", stack="zero", scale=alt.Scale(zero=True)),
        color=alt.Color("direction:N", scale=alt.Scale(range=c.SERIES[:2]), legend=alt.Legend(orient="top", title=None)),
        tooltip=["tenant_name", "direction", alt.Tooltip("sum(tokens):Q", format=",")]),
        uses_=USES, height=300)

# --- 4 cost per tenant -------------------------------------------------------------------------
title = "Cost per tenant"
if not per_tenant.empty and per_tenant.cost_usd.sum() > 0:
    cs = per_tenant.sort_values("cost_usd", ascending=False)
    title = f"{cs.tenant_name.iloc[0]} costs the most: ${cs.cost_usd.iloc[0]:,.2f} of ${cs.cost_usd.sum():,.2f}"
c.panel(title, per_tenant[per_tenant.cost_usd > 0], lambda x: alt.Chart(x).mark_bar(color=c.NEUTRAL, cornerRadiusEnd=3).encode(
    y=alt.Y("tenant_name:N", sort="-x", title=None),
    x=alt.X("cost_usd:Q", title="cost, USD (priced models only)", scale=alt.Scale(zero=True)),
    tooltip=["tenant_name", alt.Tooltip("cost_usd:Q", format="$,.2f", title="cost")]),
    uses_=USES, empty="No priced session matches these filters.", height=200)

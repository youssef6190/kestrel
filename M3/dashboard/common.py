"""Shared pieces of the Kestrel dashboard: the read-only connection, cached queries, the sidebar
filters, "data as of", the empty state and the chart style (Lab 9 rules: bars start at zero,
colour carries meaning, each title states the finding)."""

from __future__ import annotations

import datetime as dt
import html
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st

from kestrel_m3 import config

# --- colour: one meaning per colour, the same everywhere -------------------------------------
NEUTRAL = "#257de0"      # a plain count (no judgement)
GOOD = "#0aac23"         # success / allowed
BAD = "#dc3c3d"          # error / violation / denied / rogue
WARN = "#f18a59"         # suspicious but not (yet) a violation: injection, late, unlinked
MUTED = "#9c9c9c"        # context: everything else
SERIES = ["#257de0", "#f47230", "#00b894"]   # categorical identity (validated, max 3 at once)

OUTCOME_COLORS = alt.Scale(domain=["success", "error", "not finished"], range=[GOOD, BAD, MUTED])

# --- interface tokens (match .streamlit/config.toml) -------------------------------------------
INK, INK_SOFT, LINE, GRID, BRAND = "#1B2430", "#5A6472", "#D9DEE5", "#E6E9EE", "#1F4E79"
LOGO = Path(__file__).resolve().parent / "assets" / "kestrel_logo.svg"


@alt.theme.register("kestrel", enable=True)
def _kestrel_chart_theme() -> alt.theme.ThemeConfig:
    """Quiet chart chrome: soft axes and grid, no frame, the page's font; the marks carry the colour."""
    font = "Source Sans Pro, Source Sans 3, sans-serif"
    return alt.theme.ThemeConfig({"config": {
        "font": font, "background": "transparent", "view": {"stroke": None},
        "axis": {"labelColor": INK_SOFT, "titleColor": INK_SOFT, "gridColor": GRID, "domainColor": LINE,
                 "tickColor": LINE, "labelFontSize": 12, "titleFontSize": 12, "titleFontWeight": 600,
                 "labelLimit": 260},
        "legend": {"labelColor": INK, "titleColor": INK_SOFT, "labelFontSize": 12, "titleFontSize": 12,
                   "symbolType": "square"},
    }})


# --- database --------------------------------------------------------------------------------

def _connect():
    return psycopg2.connect(config.ro_dsn(), connect_timeout=5)


def _run_sql(sql: str, params: dict | None = None) -> pd.DataFrame:
    """Run one read-only query (as kestrel_ro) and return a DataFrame."""
    conn = _connect()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params or {})
            cols = [d[0] for d in cur.description]
            df = pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()
    # PostgreSQL numeric arrives as Decimal, which the charts cannot plot: use floats
    for col in df.columns:
        first = df[col].dropna().head(1)
        if len(first) and isinstance(first.iloc[0], Decimal):
            df[col] = df[col].astype("float64")
    return df


@st.cache_data(ttl=3600, show_spinner="Querying the warehouse...")
def _cached(sql: str, params: dict | None, data_as_of: str) -> pd.DataFrame:
    return _run_sql(sql, params)


def query(sql: str, params: dict | None = None) -> pd.DataFrame:
    """``_run_sql``, cached. The cache key includes the run's "data as of", so a new DAG run is never
    hidden behind an old cached chart; within one run the marts do not change, so an hour is safe."""
    run = st.session_state.get("run")
    return _cached(sql, params, "" if run is None else str(run.data_as_of))


class WarehouseUnavailable(RuntimeError):
    """PostgreSQL cannot be reached (not the same as "no pipeline run yet")."""


@st.cache_data(ttl=30, show_spinner=False)
def _latest_run_rows() -> pd.DataFrame:
    return _run_sql("""SELECT run_id, data_as_of, data_window_start, data_window_end, checks_status,
                                       finished_at
                                FROM kestrel_ops.pipeline_run ORDER BY data_as_of DESC LIMIT 1""")


def latest_run() -> pd.Series | None:
    """The newest finished dashboard_prep, or None before the first DAG run.

    Before the first run the read-only role and kestrel_ops do not exist yet: that is "no run yet".
    Anything else (server down, network) is raised, so the page says so instead of blaming the DAG.
    Cached 30 s only, so a new run shows up quickly.
    """
    try:
        df = _latest_run_rows()
    except psycopg2.errors.UndefinedTable:
        return None
    except psycopg2.OperationalError as e:
        msg = str(e).strip()
        if "password authentication failed" in msg or f'role "{config.RO_USER}" does not exist' in msg:
            return None
        raise WarehouseUnavailable(msg.splitlines()[0] if msg else "connection failed") from e
    return None if df.empty else df.iloc[0]


# --- filters ---------------------------------------------------------------------------------

@dataclass
class Filters:
    start: dt.date
    end: dt.date
    tenants: list[str] = field(default_factory=list)
    agents: list[str] = field(default_factory=list)
    versions: list[str] = field(default_factory=list)
    tools: list[str] = field(default_factory=list)
    event_types: list[str] = field(default_factory=list)
    verdicts: list[str] = field(default_factory=list)

    def where(self, *, day: str = "day", tenant: str | None = "tenant_id", agent: str | None = "agent_id",
              version: str | None = "release_version", tool: str | None = None, event_type: str | None = None,
              verdict: str | None = None) -> tuple[str, dict]:
        """A WHERE clause + params for the filters a query can honour (None = column not available)."""
        parts, p = [f"{day} BETWEEN %(start)s AND %(end)s"], {"start": self.start, "end": self.end}
        for col, values, name in ((tenant, self.tenants, "tenants"), (agent, self.agents, "agents"),
                                  (version, self.versions, "versions"), (tool, self.tools, "tools"),
                                  (event_type, self.event_types, "event_types"), (verdict, self.verdicts, "verdicts")):
            if col and values:
                parts.append(f"{col} = ANY(%({name})s)")
                p[name] = list(values)
        return " AND ".join(parts), p


def filter_options() -> dict:
    s = query("SELECT min(day) lo, max(day) hi FROM kestrel_mart.session").iloc[0]
    def col(sql):
        return [x for x in query(sql).iloc[:, 0].tolist() if x is not None]
    return {
        "lo": s.lo, "hi": s.hi,
        "tenants": col("SELECT DISTINCT tenant_id FROM kestrel_mart.session ORDER BY 1"),
        "agents": col("SELECT DISTINCT agent_id FROM kestrel_mart.session ORDER BY 1"),
        "versions": col("SELECT DISTINCT release_version FROM kestrel_mart.session ORDER BY 1"),
        "tools": col("SELECT DISTINCT tool FROM kestrel_mart.violation_daily WHERE tool IS NOT NULL ORDER BY 1"),
        "event_types": col("SELECT DISTINCT event_type FROM kestrel_mart.violation_daily ORDER BY 1"),
        "verdicts": col("SELECT DISTINCT verdict FROM kestrel_mart.violation_daily ORDER BY 1"),
    }


FILTER_KEYS = ["f_dates", "f_tenants", "f_agents", "f_versions", "f_tools", "f_event_types", "f_verdicts"]


def _reset_filters() -> None:
    for k in FILTER_KEYS:
        st.session_state.pop(k, None)


def sidebar_filters() -> Filters:
    o = filter_options()
    sb = st.sidebar
    sb.markdown("#### Filters")
    rng = sb.date_input("Date range (UTC)", value=(o["lo"], o["hi"]), min_value=o["lo"], max_value=o["hi"],
                        key="f_dates")
    start, end = (rng if isinstance(rng, (list, tuple)) and len(rng) == 2 else (o["lo"], o["hi"]))
    tenants = sb.multiselect("Tenant", o["tenants"], key="f_tenants", placeholder="All tenants")
    agents = sb.multiselect("Agent", o["agents"], key="f_agents", placeholder="All agents")
    versions = sb.multiselect("Release version", o["versions"], key="f_versions", placeholder="All releases")
    with sb.expander("Event filters", expanded=bool(st.session_state.get("f_tools") or
                                                     st.session_state.get("f_event_types") or
                                                     st.session_state.get("f_verdicts"))):
        st.caption("Used by the violations page and the session timeline.")
        tools = st.multiselect("Tool", o["tools"], key="f_tools", placeholder="All tools", help="Tool calls only")
        event_types = st.multiselect("Event type", o["event_types"], key="f_event_types", placeholder="All events")
        verdicts = st.multiselect("Verdict", o["verdicts"], key="f_verdicts", placeholder="All verdicts",
                                  help="Tool-call status, flow verdict or sandbox decision")
    sb.button("Reset filters", on_click=_reset_filters, width="stretch", icon=":material/restart_alt:")
    sb.caption("An empty filter means everything. Each panel names the filters it uses.")
    return Filters(start=start, end=end, tenants=tenants, agents=agents, versions=versions, tools=tools,
                   event_types=event_types, verdicts=verdicts)


# --- page furniture --------------------------------------------------------------------------

CSS = """
<style>
  .block-container { padding-top: 2.2rem; max-width: 1320px; }
  h1 { font-size: 2.1rem !important; font-weight: 700 !important; letter-spacing: -0.01em; margin-bottom: 0 !important; }
  .k-question { color: #5A6472; font-size: 1.08rem; margin: 0.15rem 0 1.1rem 0; max-width: 72ch; }
  .k-strip { display: flex; gap: 0.7rem; align-items: baseline; background: #FFFFFF; border: 1px solid #D9DEE5;
             border-left: 4px solid var(--k-state); border-radius: 6px; padding: 0.6rem 0.9rem; margin-bottom: 1.4rem;
             color: #1B2430; font-size: 0.95rem; line-height: 1.45; }
  .k-strip .k-dot { width: 0.62rem; height: 0.62rem; border-radius: 50%; background: var(--k-state);
                    flex: 0 0 auto; transform: translateY(0.05rem); }
  .k-strip .k-sub { color: #5A6472; }
  .k-strip code { background: #ECEFF3; color: #1B2430; padding: 0.05rem 0.3rem; border-radius: 4px; font-size: 0.85rem; }
  .k-finding { font-size: 1.12rem !important; font-weight: 600 !important; line-height: 1.35 !important;
               margin: 0.1rem 0 0.6rem 0 !important; padding: 0 !important; color: #1B2430; }
  .k-uses { color: #5A6472; font-size: 0.85rem; margin-top: 0.2rem; }
  [data-testid="stMetricValue"] { font-size: 1.9rem; font-weight: 650; }
  [data-testid="stMetricLabel"] p { color: #5A6472; font-size: 0.92rem; }
</style>
"""

STATE = {"passed": ("#0aac23", "Checks passed."), "failed": ("#dc3c3d", "Checks failed: treat these numbers with care."),
         None: ("#f1b20f", "Checks are still running.")}


def inject_css() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


def page_header(title: str, question: str) -> None:
    """Title, the question the page answers, and the status strip (data as of + checks)."""
    st.title(title, anchor=False)
    st.markdown(f'<p class="k-question">{html.escape(question)}</p>', unsafe_allow_html=True)
    run = st.session_state["run"]
    color, checks = STATE.get(run.checks_status, STATE[None])
    ws, we, asof = run.data_window_start, run.data_window_end, run.data_as_of
    window = (f"Sessions from {ws.day} {ws:%b} to {we.day} {we:%b %Y}."
              if pd.notna(run.data_window_start) and pd.notna(run.data_window_end) else "")
    st.markdown(
        f'<div class="k-strip" style="--k-state:{color}"><span class="k-dot"></span><span>'
        f'<b>Data as of {asof.day} {asof:%b %Y, %H:%M} UTC</b>, from pipeline run '
        f'<code>{html.escape(str(run.run_id))}</code>. {checks} <span class="k-sub">{window}</span></span></div>',
        unsafe_allow_html=True)


def data_as_of(run: pd.Series) -> None:          # kept for callers outside the pages
    st.caption(f"Data as of {run.data_as_of:%Y-%m-%d %H:%M} UTC, run {run.run_id}")


def kpis(items: list[tuple[str, str, str | None]]) -> None:
    """A row of headline numbers: (label, value, help)."""
    for col, (label, value, help_) in zip(st.columns(len(items)), items):
        col.metric(label, value, help=help_, border=True)


def uses(*names: str) -> None:
    st.markdown(f'<div class="k-uses">Filters used: {html.escape(", ".join(names))}</div>', unsafe_allow_html=True)


def chart(df: pd.DataFrame, build, empty: str = "No data matches these filters.", height: int = 320) -> None:
    """Draw ``build(df)`` or, when the filters leave nothing, an explicit empty state."""
    if df is None or df.empty:
        st.info(f"**Nothing to show.** {empty} Widen the date range or clear a filter in the sidebar.",
                icon=":material/filter_alt_off:")
        return
    st.altair_chart(build(df).properties(height=height), width="stretch", theme=None)


def panel(title: str, df: pd.DataFrame, build, *, uses_: list[str], empty: str = "No data matches these filters.",
          height: int = 320, note: str | None = None) -> None:
    """One bordered panel: the finding as its title, the chart (or empty state), then the filters it uses."""
    with st.container(border=True):
        finding(title)
        chart(df, build, empty=empty, height=height)
        uses(*uses_)
        if note:
            st.caption(note)


def rows_height(df: pd.DataFrame, per_row: int = 25, minimum: int = 160) -> int:
    """Height for a horizontal bar chart: about one bar per 25 px, so one bar is not a wall."""
    return max(minimum, per_row * (0 if df is None else len(df)) + 60)


def finding(text: str) -> None:
    """A chart title that states what the chart shows."""
    st.markdown(f'<h4 class="k-finding">{html.escape(text)}</h4>', unsafe_allow_html=True)


def pct(n, d) -> float | None:
    return None if not d else 100.0 * float(n) / float(d)


def fmt_pct(x) -> str:
    return "–" if x is None or pd.isna(x) else f"{x:.1f}%"

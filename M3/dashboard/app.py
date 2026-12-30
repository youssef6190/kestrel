"""Kestrel security dashboard (Streamlit): overview first, then detail.

    streamlit run dashboard/app.py          # in compose: http://localhost:8501

Reads the warehouse as the read-only role kestrel_ro; the marts are refreshed by the DAG task
dashboard_prep, which also records the "data as of" time shown on every page.
"""

import sys
from pathlib import Path

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))          # dashboard/common.py
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))      # kestrel_m3

import common  # noqa: E402

st.set_page_config(page_title="Kestrel: agent security", page_icon=":material/shield:", layout="wide")
common.inject_css()
st.logo(str(common.LOGO), size="large")

try:
    run = common.latest_run()
except common.WarehouseUnavailable as e:
    st.title("Kestrel agent security")
    st.error(f"The warehouse cannot be reached ({e}). Is the stack running? `docker compose ps` in M3/.",
             icon=":material/cloud_off:")
    st.stop()
if run is None:
    st.title("Kestrel agent security")
    st.warning("No pipeline run has finished its dashboard step yet, so there is nothing to show. "
               "Trigger the DAG **kestrel_pipeline** in Airflow (http://localhost:8080) and reload this page "
               "when its `dashboard_prep` task is green. (If a run did finish, the read-only role cannot log in: "
               "check `KESTREL_RO_PASSWORD`.)", icon=":material/hourglass_empty:")
    st.stop()

if run.data_window_start is None or run.data_window_end is None:
    st.title("Kestrel agent security")
    st.warning(f"The latest pipeline run (`{run.run_id}`) finished, but the warehouse holds no sessions, so there "
               "is nothing to chart. Check that run's `clean_integrate` and `warehouse_load` logs in Airflow.",
               icon=":material/inbox:")
    st.stop()

pages = [
    st.Page("views/overview.py", title="Fleet overview", icon=":material/dashboard:", default=True),
    st.Page("views/agents.py", title="Agents & releases", icon=":material/smart_toy:"),
    st.Page("views/violations.py", title="Violations over time", icon=":material/gpp_bad:"),
    st.Page("views/drift.py", title="Goal drift", icon=":material/alt_route:"),
    st.Page("views/quality.py", title="Data quality & stream", icon=":material/fact_check:"),
    st.Page("views/timeline.py", title="Session timeline", icon=":material/timeline:"),
]
page = st.navigation(pages)
st.session_state["run"] = run                      # first: queries key their cache on its data_as_of
st.session_state["filters"] = common.sidebar_filters()
page.run()

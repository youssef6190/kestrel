"""Every dashboard page runs without an exception, headless (Streamlit's AppTest, no browser).

Needs the warehouse after a DAG run (read-only role), like the live MCP tests.
"""

from pathlib import Path

import pytest

import server   # mcp_server/server.py: reuse its connection check

DASH = Path(__file__).resolve().parents[1] / "dashboard"
PAGES = ["views/overview.py", "views/agents.py", "views/violations.py", "views/drift.py", "views/quality.py",
         "views/timeline.py"]


def _db_ok() -> bool:
    try:
        server.connect().close()
        return True
    except Exception:                                   # noqa: BLE001
        return False


pytestmark = [pytest.mark.db, pytest.mark.skipif(not _db_ok(), reason="warehouse / kestrel_ro not reachable")]


@pytest.fixture()
def app():
    from streamlit.testing.v1 import AppTest
    return AppTest.from_file(str(DASH / "app.py"), default_timeout=120)


@pytest.mark.parametrize("page", PAGES)
def test_page_renders(app, page):
    app.run()
    if page != PAGES[0]:
        app.switch_page(page).run()
    assert not app.exception, [e.value for e in app.exception]
    assert app.title and app.title[0].value                       # the page title
    assert any("Data as of" in m.value for m in app.markdown)       # the status strip on every page


def test_empty_state_for_a_filter_that_matches_nothing(app):
    app.run()
    app.switch_page("views/agents.py").run()
    app.multiselect(key="f_agents").set_value(["ag_019"]).run()    # ag_019 has no policy: no checked tool calls
    assert not app.exception
    assert any("Nothing to show" in i.value for i in app.info)


def test_reset_filters(app):
    app.run()
    app.multiselect(key="f_tenants").set_value(["tn_001"]).run()
    app.button[0].click().run()                                    # the only button: "Reset filters"
    assert app.multiselect(key="f_tenants").value == []

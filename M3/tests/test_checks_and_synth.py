"""Pure-logic tests: the snapshot comparison of the checks task, and the generator's building blocks."""

import numpy as np
import pandas as pd

from kestrel_m3 import checks, config


def snap(rows, md5):
    return pd.DataFrame({"schema": ["kestrel_dw"] * len(rows), "table": [f"t{i}" for i in range(len(rows))],
                         "kind": "table", "rows": rows, "md5": md5})


def test_compare_identical():
    a = snap([1, 2], ["x", "y"])
    m = checks.compare(a, a.copy(), "run1", "run2")
    assert m.rows_equal.all() and m.checksum_equal.all()


def test_compare_detects_changed_and_missing_tables():
    a = snap([1, 2], ["x", "y"])
    b = snap([1, 2], ["x", "CHANGED"])
    assert not checks.compare(a, b, "a", "b").checksum_equal.iloc[1]
    c = snap([1], ["x"])
    m = checks.compare(a, c, "a", "c")
    assert len(m) == 2 and not (m.rows_equal & m.checksum_equal).all()


def test_run_dir_is_windows_safe():
    d = config.run_dir("manual__2026-12-06T14:50:26.390596+00:00")
    assert ":" not in d.name and "+" not in d.name


def test_learn_rates_and_poisson_seed():
    import generator as g
    fs = pd.DataFrame({"tenant_id": ["tn_1"] * 4 + ["tn_2"] * 2,
                       "start_time_utc": pd.to_datetime(["2026-03-01 10:05", "2026-03-01 10:50", "2026-03-02 10:10",
                                                         "2026-03-02 23:00", "2026-03-01 00:01", "2026-03-02 00:02"],
                                                        utc=True)})
    r = g.learn_rates(fs).set_index(["tenant_id", "hour"]).rate
    assert r[("tn_1", 10)] == 1.5 and r[("tn_1", 23)] == 0.5 and r[("tn_2", 0)] == 1.0 and r[("tn_2", 5)] == 0
    assert len(r) == 48                                 # every tenant x hour, zeros included
    draw = lambda seed: np.random.default_rng(seed).poisson(r.to_numpy())  # noqa: E731
    assert (draw(42) == draw(42)).all()


def test_tvd():
    import run_all
    a = pd.Series({"x": 50, "y": 50})
    assert run_all.tvd(a, a) == 0
    assert run_all.tvd(a, pd.Series({"z": 10})) == 1
    assert run_all.tvd(a, pd.Series({"x": 75, "y": 25})) == 0.25


def test_syslog_round_trip():
    import generator as g
    t = pd.Timestamp("2026-03-07 09:05:03", tz="UTC")
    assert g.syslog(t) == "Mar  7 09:05:03"
    assert g.parse_syslog(g.syslog(t)) == t

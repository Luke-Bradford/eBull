"""#3787: the drawdown re-underwriting research script's pure parts (trigger, scan, arms, spells, table, read-only)."""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path

import pytest

from scripts.research_3787 import drawdown_reunderwriting as dr

SEVERITY = {"1.03": "critical", "2.02": "material", "9.01": "informational"}
M = [date(2020, m, 1) for m in range(1, 13)]


def test_trigger_cut_is_the_nearest_rank_percentile() -> None:
    returns = {i: i / 100 for i in range(1, 101)}  # 0.01 .. 1.00
    assert dr.trigger_cut(returns, 0.10) == pytest.approx(0.10)
    assert dr.trigger_cut(returns, 0.20) == pytest.approx(0.20)


def test_trigger_cut_refuses_an_empty_cross_section() -> None:
    with pytest.raises(ValueError):
        dr.trigger_cut({}, 0.10)


def test_classify_uses_only_filings_dated_inside_the_window() -> None:
    filings = [
        (date(2020, 3, 5), ("1.03",)),  # inside the window, critical
        (date(2020, 4, 2), ("1.03",)),  # filed after the window closed: not known at the trigger
        (date(2020, 2, 28), ("1.03",)),  # before the window opened
    ]
    assert dr.classify(filings, date(2020, 3, 1), date(2020, 3, 31), SEVERITY) == "adverse"
    assert dr.classify(filings[1:2], date(2020, 3, 1), date(2020, 3, 31), SEVERITY) == "no_news"


def test_classify_levels() -> None:
    win = (date(2020, 3, 1), date(2020, 3, 31))
    assert dr.classify([(date(2020, 3, 9), ("2.02", "9.01"))], *win, SEVERITY) == "news"
    assert dr.classify([(date(2020, 3, 9), ("9.01",))], *win, SEVERITY) == "no_news"
    assert dr.classify([(date(2020, 3, 9), ("9.99",))], *win, SEVERITY) == "no_news"  # unknown code is never critical
    assert dr.classify([], *win, SEVERITY) == "no_news"
    assert dr.classify(None, *win, SEVERITY) == "unknown"  # no archive coverage is not "no news"


def test_forward_return_compounds_and_reports_a_cash_out() -> None:
    ret = {M[1]: 0.10, M[2]: -0.50, M[3]: 0.20}
    assert dr.forward_return(ret, M, M[0], 2) == (pytest.approx(1.1 * 0.5 - 1), False)
    # the name has no bar after M[3]: it earns its last available return, then sits in cash
    got = dr.forward_return(ret, M, M[0], 6)
    assert got is not None
    r, cashed = got
    assert r == pytest.approx(1.1 * 0.5 * 1.2 - 1)
    assert cashed is True


def test_forward_return_none_when_the_horizon_runs_past_the_data() -> None:
    assert dr.forward_return({}, M[:3], M[1], 3) is None


def test_arms_apply_the_exit_cost_once_and_only_when_exiting() -> None:
    a, b, c = dr.arm_returns(-0.20, "adverse", 0.001)
    assert (a, b, c) == (pytest.approx(-0.20), pytest.approx(-0.001), pytest.approx(-0.001))
    a, b, c = dr.arm_returns(0.30, "no_news", 0.001)
    assert (a, b, c) == (pytest.approx(0.30), pytest.approx(-0.001), pytest.approx(0.30))
    a, b, c = dr.arm_returns(0.30, "news", 0.001)
    assert c == pytest.approx(0.30)  # only adverse information exits in arm (c)


def test_arms_refuse_unknown_information() -> None:
    with pytest.raises(ValueError):
        dr.arm_returns(0.1, "unknown", 0.001)


def test_spells_are_continuous_runs_of_book_membership() -> None:
    book = {M[0]: [1, 2], M[1]: [1, 3], M[2]: [1, 2], M[3]: [3]}
    got = sorted(dr.spells(book, M[:4]))
    assert got == [(1, M[0], M[2]), (2, M[0], M[0]), (2, M[2], M[2]), (3, M[1], M[1]), (3, M[3], M[3])]


def test_stop_hit_before_uses_months_before_the_trigger() -> None:
    # entry at M[0] with a 10% monthly sd: a 3 sd stop sits 30% below entry
    ret = {M[1]: -0.20, M[2]: -0.15, M[3]: 0.05}
    assert dr.stop_hit_before(ret, M, entry=M[0], trigger=M[3], sd=0.10, k=3.0) is True  # 0.8 * 0.85 = 0.68 < 0.70
    assert (
        dr.stop_hit_before(ret, M, entry=M[0], trigger=M[2], sd=0.10, k=3.0) is False
    )  # trigger month itself excluded


def test_bootstrap_mean_ci_clusters_by_month_and_is_seeded() -> None:
    by_month = {M[0]: [0.1, 0.1], M[1]: [-0.1], M[2]: [0.2, 0.2, 0.2]}
    lo, hi = dr.cluster_bootstrap_ci(by_month, draws=200, seed=1)
    assert lo <= hi
    assert (lo, hi) == dr.cluster_bootstrap_ci(by_month, draws=200, seed=1)


def test_render_table_names_every_arm_and_horizon() -> None:
    cells = {(h, arm): dr.Cell(n=10, mean=0.01, median=0.0, lo=-0.01, hi=0.02) for h in dr.HORIZONS for arm in dr.ARMS}
    text = dr.render_table("Headline", cells)
    for arm in dr.ARMS:
        assert arm in text
    for h in dr.HORIZONS:
        assert f"{h}m" in text


def test_connection_is_read_only_and_the_script_writes_nothing() -> None:
    source = Path(dr.__file__).read_text()
    assert "default_transaction_read_only=on" in source
    assert "statement_timeout" in source
    assert not re.search(r"\b(INSERT|UPDATE|DELETE|DROP|TRUNCATE|ALTER)\b\s", source.replace("# ", "")), "no writes"
    assert "execution_guard" not in source and "order" not in {
        w.lower() for w in re.findall(r"^import (\w+)", source, re.M)
    }

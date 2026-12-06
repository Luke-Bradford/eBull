"""Pure calculations behind the live portfolio Book analytics readers."""

from decimal import Decimal

from app.services.portfolio_book_analytics import exposure_summary, risk_summary


def test_exposure_groups_sectors_and_top_five_by_marked_value() -> None:
    result = exposure_summary([("Technology", Decimal("60")), ("Technology", Decimal("20")), (None, Decimal("20"))])
    assert result.total_market_value == Decimal("100")
    assert result.top_five_concentration == Decimal("1")
    assert [(item.sector, item.weight) for item in result.sectors] == [
        ("Technology", Decimal("0.8")),
        ("Unknown", Decimal("0.2")),
    ]


def test_risk_summary_reports_drawdown_and_insufficient_history() -> None:
    result = risk_summary([Decimal("0.1"), Decimal("-0.2"), Decimal("0.1")])
    assert result.max_drawdown == Decimal("-0.2")
    assert result.observations == 3
    assert result.status == "insufficient_history"


def test_risk_summary_empty_input_is_insufficient_history() -> None:
    assert risk_summary([]).observations == 0


def test_risk_summary_ok_calculates_volatility_sharpe_and_beta() -> None:
    returns = [Decimal("0.01") if i % 2 else Decimal("-0.01") for i in range(20)]
    result = risk_summary(returns, returns)
    assert result.status == "ok"
    assert result.volatility is not None and result.sharpe is not None
    assert result.beta == Decimal("1")

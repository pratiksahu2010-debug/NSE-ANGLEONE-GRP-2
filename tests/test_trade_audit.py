from datetime import datetime, timedelta, timezone

from research.trade_audit import audit_trades, normalize_trade


def trade(**overrides):
    row = {
        "engine_name": "SQUEEZE_EXPANSION",
        "signal_type": "CALL",
        "entry_timestamp": "2026-12-01T09:30:00+05:30",
        "exit_timestamp": "2026-12-01T10:00:00+05:30",
        "entry_price": "100",
        "stop_loss": "99",
        "exit_price": "102",
        "exit_reason": "TP1",
        "mfe_points": "2.5",
        "mae_points": "0.4",
        "costs_points": "0.1",
        "slippage_points": "0.1",
        "regime": "TREND",
        "score": "82",
    }
    row.update(overrides)
    return row


def test_net_r_and_segmented_metrics_account_for_costs():
    report = audit_trades([
        trade(),
        trade(signal_type="PUT", engine_name="RELATIVE_STRENGTH",
              exit_price="98", exit_reason="TP1", regime="SIDEWAYS"),
        trade(exit_price="99", exit_reason="SL", regime="TREND"),
    ])
    assert report["accepted_trades"] == 3
    assert report["overall"]["net_r"] == 1.4
    assert report["overall"]["trades"] == 3
    assert "SQUEEZE_EXPANSION|CALL" in report["segments"]["engine_direction"]
    assert "SIDEWAYS" in report["segments"]["by_regime"]
    assert report["overall"]["costs_included"] is True


def test_invalid_risk_and_timezone_are_rejected_not_silently_counted():
    report = audit_trades([
        trade(stop_loss="100"),
        trade(entry_timestamp="2026-12-01T09:30:00"),
        trade(),
    ])
    assert report["accepted_trades"] == 1
    assert len(report["rejected_rows"]) == 2


def test_put_direction_calculates_profit_correctly():
    result = normalize_trade(trade(signal_type="PUT", exit_price="98",
                                   costs_points="0", slippage_points="0"))
    assert result["gross_r"] == 2.0
    assert result["net_r"] == 2.0


def test_loss_streak_and_drawdown_are_ordered_by_exit_time():
    rows = [
        trade(exit_timestamp="2026-12-01T10:00:00+05:30", exit_price="99"),
        trade(exit_timestamp="2026-12-01T10:05:00+05:30", exit_price="98"),
        trade(exit_timestamp="2026-12-01T10:10:00+05:30", exit_price="102"),
    ]
    metrics = audit_trades(rows)["overall"]
    assert metrics["max_consecutive_losses"] == 2
    assert metrics["max_drawdown_r"] == 2.4

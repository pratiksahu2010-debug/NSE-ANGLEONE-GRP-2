from datetime import datetime
from zoneinfo import ZoneInfo

from market_data.angelone_adapter import AngelOneAdapter


IST = ZoneInfo("Asia/Kolkata")


def test_history_warmup_is_available_after_premarket_window():
    # A service started during the live session must not defer warm-up to tomorrow.
    now = datetime(2026, 12, 18, 13, 16, tzinfo=IST)
    assert AngelOneAdapter._is_history_window_open(now) is True


def test_history_warmup_is_available_outside_exchange_hours():
    # Historical candles remain fetchable after the cash market closes.
    now = datetime(2026, 12, 18, 18, 30, tzinfo=IST)
    assert AngelOneAdapter._is_history_window_open(now) is True


def test_history_warmup_is_available_on_weekends():
    # A weekend restart can still seed the most recent completed trading sessions.
    now = datetime(2026, 12, 20, 10, 0, tzinfo=IST)
    assert AngelOneAdapter._is_history_window_open(now) is True

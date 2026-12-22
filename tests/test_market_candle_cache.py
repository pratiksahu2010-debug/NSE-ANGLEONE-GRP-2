from datetime import datetime
from zoneinfo import ZoneInfo

from database.models import MarketCandle
from market_data.angelone_adapter import AngelOneAdapter


def test_market_candle_cache_has_unique_symbol_exchange_timestamp_key():
    indexes = list(MarketCandle.__table__.indexes)
    assert any(
        index.unique
        and tuple(column.name for column in index.columns)
        == ("symbol", "exchange", "timestamp")
        for index in indexes
    )


def test_history_cache_validation_counts_only_completed_unique_bars():
    ist = ZoneInfo("Asia/Kolkata")
    now = datetime(2026, 12, 17, 10, 0, tzinfo=ist)
    rows = [
        ["2026-12-17T09:15:00+05:30", 100, 102, 99, 101, 1000],
        ["2026-12-17T09:20:00+05:30", 101, 103, 100, 102, 1200],
        ["2026-12-17T09:20:00+05:30", 101, 103, 100, 102, 1200],
        ["2026-12-17T10:00:00+05:30", 102, 104, 101, 103, 900],
    ]
    assert AngelOneAdapter._count_valid_history_rows(rows, "5min", now=now) == 2

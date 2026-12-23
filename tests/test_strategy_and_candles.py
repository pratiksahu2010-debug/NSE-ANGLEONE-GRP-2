from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from candles.candle_builder import CandleBuilder
from indicators.adx_di import calculate_adx
from notifications.telegram import TelegramRateLimiter
import asyncio
import numpy as np

IST = ZoneInfo("Asia/Kolkata")


def test_boundary_tick_closes_previous_bar_before_new_tick_is_added():
    builder = CandleBuilder("5min")
    builder.process_tick("RELIANCE", "NSE", 100.0, 2, datetime(2026, 12, 15, 9, 15, tzinfo=IST))
    builder.process_tick("RELIANCE", "NSE", 100.4, 3, datetime(2026, 12, 15, 9, 19, tzinfo=IST))

    completed = builder.process_tick(
        "RELIANCE", "NSE", 101.0, 7, datetime(2026, 12, 15, 9, 20, tzinfo=IST)
    )

    assert completed is not None
    assert completed["open"] == 100.0
    assert completed["close"] == 100.4
    assert completed["volume"] == 5
    assert completed["timestamp"].minute == 15

    # The boundary tick is the first tick of the next bar, not lost or merged.
    next_completed = builder.process_tick(
        "RELIANCE", "NSE", 102.0, 1, datetime(2026, 12, 15, 9, 25, tzinfo=IST)
    )
    assert next_completed is not None
    assert next_completed["open"] == 101.0
    assert next_completed["close"] == 101.0
    assert next_completed["volume"] == 7
    builder.process_tick(
        "RELIANCE", "NSE", 103.0, 2, datetime(2026, 12, 15, 9, 29, tzinfo=IST)
    )
    third_completed = builder.process_tick(
        "RELIANCE", "NSE", 104.0, 1, datetime(2026, 12, 15, 9, 30, tzinfo=IST)
    )
    assert third_completed is not None
    assert third_completed["open"] == 102.0
    assert third_completed["close"] == 103.0
    assert third_completed["volume"] == 3


def test_wilder_adx_is_not_available_before_full_seed_and_di_is_directional():
    closes = np.linspace(100.0, 140.0, 40)
    highs = closes + 1.0
    lows = closes - 1.0
    adx, plus_di, minus_di = calculate_adx(highs, lows, closes, period=14)

    assert np.isnan(adx[26])
    assert np.isfinite(adx[27])
    assert adx[27] > 90.0
    assert plus_di[-1] > minus_di[-1]


def test_telegram_rate_limiter_initializes_chat_window():
    limiter = TelegramRateLimiter(max_rate=100, group_max_rate=20, group_seconds=60)

    async def exercise():
        await limiter.wait_if_needed("-10012345")

    asyncio.run(exercise())
    assert limiter._message_count["-10012345"] == 1
    assert "-10012345" in limiter._last_reset


def test_candle_builder_ignores_out_of_order_tick_within_active_bar():
    builder = CandleBuilder("5min")
    builder.process_tick("RELIANCE", "NSE", 100.0, 10, datetime(2026, 12, 15, 9, 15, 10, tzinfo=IST))
    builder.process_tick("RELIANCE", "NSE", 102.0, 5, datetime(2026, 12, 15, 9, 16, tzinfo=IST))
    # Late packet must not rewind the close or add stale volume.
    builder.process_tick("RELIANCE", "NSE", 99.0, 50, datetime(2026, 12, 15, 9, 15, 30, tzinfo=IST))
    completed = builder.process_tick("RELIANCE", "NSE", 103.0, 1, datetime(2026, 12, 15, 9, 20, tzinfo=IST))
    assert completed is not None
    assert completed["close"] == 102.0
    assert completed["volume"] == 15


from options.contract_selector import normalize_strike, parse_expiry


def test_option_contract_selector_normalizes_scrip_master_strikes_and_expiries():
    assert normalize_strike("2250000") == 22500.0
    assert normalize_strike("22500.0") == 22500.0
    assert parse_expiry("31DEC2026").isoformat() == "2026-12-31"
    assert parse_expiry("2026-12-31").isoformat() == "2026-12-31"


from database.outcomes import resolve_signal_exit


def test_outcome_resolution_uses_stop_first_when_stop_and_target_share_bar():
    reason, price = resolve_signal_exit("CALL", 100.0, 106.0, 97.0, 98.0, 104.0, 106.0)
    assert reason == "SL"
    assert price == 98.0


def test_outcome_resolution_handles_opening_gap_and_put_direction():
    reason, price = resolve_signal_exit("CALL", 107.0, 108.0, 105.0, 98.0, 104.0, 106.0)
    assert (reason, price) == ("TP2", 107.0)
    reason, price = resolve_signal_exit("PUT", 100.0, 103.0, 94.0, 105.0, 96.0, 94.0)
    assert (reason, price) == ("TP1", 96.0)


def test_history_seed_does_not_double_count_live_completed_bar_vwap(monkeypatch):
    from datetime import timedelta
    import candles.candle_builder as candle_builder

    # Freeze inside the regular session so this regression is independent of
    # CI wall-clock time (including runs after the 15:30 close).
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            fixed = datetime(2026, 12, 23, 10, 20, tzinfo=IST)
            return fixed if tz is None else fixed.astimezone(tz)

    monkeypatch.setattr(candle_builder, "datetime", FrozenDateTime)
    builder = CandleBuilder("5min")
    now = datetime(2026, 12, 23, 10, 20, tzinfo=IST)
    current_bucket = now.replace(minute=(now.minute // 5) * 5, second=0, microsecond=0)
    live_bar_start = current_bucket - timedelta(minutes=10)

    # This bar has already contributed 100 shares to the live session VWAP.
    builder.process_tick("RELIANCE", "NSE", 100.0, 100, live_bar_start)
    builder.process_tick("RELIANCE", "NSE", 101.0, 0, live_bar_start + timedelta(minutes=5))

    earlier = live_bar_start - timedelta(minutes=5)
    rows = [
        [earlier.isoformat(), 89.0, 91.0, 88.0, 90.0, 50],
        [live_bar_start.isoformat(), 99.0, 101.0, 98.0, 100.0, 100],
    ]
    assert builder.seed_history("RELIANCE", "NSE", rows) == 1  # only the pre-live bar is newly seeded

    vwap_state = builder._vwap["RELIANCE|NSE"]
    # Add the older REST bar (typical price 89.67 x 50), but not the live bar again.
    expected_pv = ((91.0 + 88.0 + 90.0) / 3.0) * 50 + 100.0 * 100
    assert vwap_state["volume"] == 150
    assert abs(vwap_state["pv"] - expected_pv) < 1e-6


def test_seeded_symbol_can_run_without_waiting_for_global_warmup():
    from main import _has_seeded_history

    class Client:
        history_warmup_complete = False
        history_seeded_symbols = {"RELIANCE"}

    client = Client()
    assert _has_seeded_history(client, "RELIANCE")
    client.history_seeded_symbols = set()
    assert not _has_seeded_history(client, "RELIANCE")
    client.history_warmup_complete = True
    client.history_seeded_symbols = {"RELIANCE"}
    assert _has_seeded_history(client, "RELIANCE")
    assert not _has_seeded_history(client, "TCS")
    assert not _has_seeded_history(None, "RELIANCE")


def test_outcome_uses_fixed_alert_targets_with_actual_next_open_entry(monkeypatch):
    from types import SimpleNamespace
    import database.repository as repository

    outcome = SimpleNamespace(
        status="PENDING", entry_price=None, opened_at=None, mfe=0.0, mae=0.0,
        exit_reason=None, exit_price=None, r_multiple=None, closed_at=None,
    )
    signal = SimpleNamespace(
        signal_type="CALL", symbol="RELIANCE",
        timestamp_utc=datetime(2026, 12, 21, 10, 15, tzinfo=IST), stop_loss=98.0, target_1=103.0, target_2=104.0,
    )

    class Result:
        def all(self):
            return [(outcome, signal)]

    class Session:
        committed = False
        async def execute(self, statement):
            return Result()
        async def commit(self):
            self.committed = True
        async def rollback(self):
            pass
        async def close(self):
            pass

    session = Session()
    async def get_session():
        return session
    monkeypatch.setattr(repository, "get_session", get_session)
    stamp = datetime(2026, 12, 21, 10, 25, tzinfo=IST)
    changed = asyncio.run(repository.update_signal_outcomes({"RELIANCE": {
        "timestamp": stamp, "open": 101.0, "high": 103.2, "low": 100.8, "close": 102.5,
    }}))
    assert changed == 1
    assert session.committed
    assert outcome.entry_price == 101.0
    assert outcome.exit_reason == "TP1"
    assert outcome.exit_price == 103.0
    # Fixed alert target: (103 - actual entry 101) / (entry 101 - stop 98).
    assert abs(outcome.r_multiple - (2.0 / 3.0)) < 1e-9


def test_outcome_skips_entry_when_next_open_has_crossed_structural_stop(monkeypatch):
    from types import SimpleNamespace
    import database.repository as repository

    outcome = SimpleNamespace(
        status="PENDING", entry_price=None, opened_at=None, mfe=0.0, mae=0.0,
        exit_reason=None, exit_price=None, r_multiple=None, closed_at=None,
    )
    signal = SimpleNamespace(signal_type="CALL", symbol="RELIANCE",
        timestamp_utc=datetime(2026, 12, 21, 10, 15, tzinfo=IST), stop_loss=98.0, target_1=103.0, target_2=104.0)

    class Result:
        def all(self):
            return [(outcome, signal)]

    class Session:
        async def execute(self, statement):
            return Result()
        async def commit(self):
            pass
        async def rollback(self):
            pass
        async def close(self):
            pass

    async def get_session():
        return Session()
    monkeypatch.setattr(repository, "get_session", get_session)
    changed = asyncio.run(repository.update_signal_outcomes({"RELIANCE": {
        "timestamp": datetime(2026, 12, 21, 10, 25, tzinfo=IST),
        "open": 97.0, "high": 99.0, "low": 96.5, "close": 98.0,
    }}))
    assert changed == 1
    assert outcome.status == "SKIPPED"
    assert outcome.exit_reason == "GAP_THROUGH_SL"
    assert outcome.entry_price is None


def test_outcome_skips_entry_when_next_open_has_already_reached_target(monkeypatch):
    from types import SimpleNamespace
    import database.repository as repository

    outcome = SimpleNamespace(
        status="PENDING", entry_price=None, opened_at=None, mfe=0.0, mae=0.0,
        exit_reason=None, exit_price=None, r_multiple=None, closed_at=None,
    )
    signal = SimpleNamespace(signal_type="CALL", symbol="RELIANCE",
        timestamp_utc=datetime(2026, 12, 21, 10, 15, tzinfo=IST), stop_loss=98.0, target_1=103.0, target_2=104.0)

    class Result:
        def all(self):
            return [(outcome, signal)]

    class Session:
        async def execute(self, statement):
            return Result()
        async def commit(self):
            pass
        async def rollback(self):
            pass
        async def close(self):
            pass

    async def get_session():
        return Session()
    monkeypatch.setattr(repository, "get_session", get_session)
    changed = asyncio.run(repository.update_signal_outcomes({"RELIANCE": {
        "timestamp": datetime(2026, 12, 21, 10, 25, tzinfo=IST),
        "open": 103.5, "high": 104.0, "low": 103.2, "close": 103.8,
    }}))
    assert changed == 1
    assert outcome.status == "SKIPPED"
    assert outcome.exit_reason == "GAP_THROUGH_TP1"
    assert outcome.entry_price is None

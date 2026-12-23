"""Group 2 engines and clock-based candle closing, on synthetic data."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from candles.candle_builder import CandleBuilder
from strategies.group2 import Group2Strategy, RELATIVE, SQUEEZE, Signal, select_engine_candidate
from strategies.trade_management import find_choch_exit, should_exit_no_progress

IST = ZoneInfo("Asia/Kolkata")
DAYS = [datetime(2026, 12, d, 9, 15, tzinfo=IST) for d in (15, 16, 17, 18, 21)]


def bar(stamp, o, h, l, c, v=1000.0):
    return {"exchange": "NSE", "timestamp": stamp, "open": o, "high": h, "low": l, "close": c, "volume": v}


def sessions(today_bars, wide=1.5):
    """Four volatile prior sessions, then ``today_bars``."""
    bars = []
    for day in DAYS[:-1]:
        for i in range(75):
            c = 100 + (wide if (i // 5) % 2 else -wide)
            bars.append(bar(day + timedelta(minutes=5 * i), 100, c + 0.6, c - 0.6, c))
    return bars + today_bars


def squeeze_day(direction=1, volume=3000.0):
    today = []
    for i in range(30):
        c = 100 + (0.05 if i % 2 else -0.05)
        today.append(bar(DAYS[-1] + timedelta(minutes=5 * i), 100, c + 0.1, c - 0.1, c))
    stamp = DAYS[-1] + timedelta(minutes=150)
    close = 100 + 0.45 * direction
    today.append(bar(stamp, 100, max(100, close) + 0.02, min(100, close) - 0.02, close, volume))
    return stamp, sessions(today)


def run(stamp, histories, strategy=None, delay=10):
    now = stamp + timedelta(minutes=5, seconds=delay)
    return (strategy or Group2Strategy()).evaluate_bucket(stamp, histories, now=now)


def test_squeeze_release_long_and_short():
    for direction, side in ((1, "CALL"), (-1, "PUT")):
        stamp, history = squeeze_day(direction)
        signals = run(stamp, {"RELIANCE": history})
        assert [(s.engine_name, s.signal_type) for s in signals] == [(SQUEEZE, side)], signals
        s = signals[0]
        assert (s.entry - s.stop_loss) * direction > 0 and (s.target_1 - s.entry) * direction > 0


def test_squeeze_needs_participation_and_fresh_data():
    stamp, history = squeeze_day(volume=900.0)
    assert run(stamp, {"RELIANCE": history}) == []
    stamp, history = squeeze_day()
    assert run(stamp, {"RELIANCE": history}, delay=600) == []


def test_cooldown_and_release():
    stamp, history = squeeze_day()
    strategy = Group2Strategy()
    first = run(stamp, {"RELIANCE": history}, strategy)
    assert first and run(stamp, {"RELIANCE": history}, strategy) == []
    strategy.release_signal(first[0])
    assert run(stamp, {"RELIANCE": history}, strategy)


def test_relative_strength_requires_benchmark_and_leadership():
    moves = [0, .1, .2, .3, .4, .5, .6, .7, .8, .9, 1.0, 1.1, 1.2, 1.3, 1.4, 1.5,
             1.6, 1.7, 1.8, 1.9, 2.0, 2.1, 2.2, 2.3, 2.15, 2.25, 2.45, 2.35, 2.4, 2.52]
    today, previous = [], 100.0
    for i, move in enumerate(moves):
        close = 100 + move
        low = min(previous, close) - 0.4 - (0.2 if i == 24 else 0)
        today.append(bar(DAYS[-1] + timedelta(minutes=5 * i), previous, max(previous, close) + 0.02,
                         low, close, 2500.0 if i == len(moves) - 1 else 1200.0))
        previous = close
    stamp = today[-1]["timestamp"]
    flat = sessions([bar(b["timestamp"], 100, 100.1, 99.9, 100) for b in today], wide=0.3)
    histories = {"NIFTY": flat, "SUNPHARMA": sessions(today, wide=0.3)}
    for i in range(20):
        histories[f"PEER{i}"] = flat
    signals = run(stamp, histories)
    mine = [s for s in signals if s.symbol == "SUNPHARMA"]
    assert mine and mine[0].engine_name == RELATIVE and mine[0].signal_type == "CALL", signals
    del histories["NIFTY"]
    assert run(stamp, histories) == []


def test_clock_closes_last_bar_and_ignores_late_and_preopen_ticks():
    builder = CandleBuilder("5min")
    day = DAYS[-1]
    assert builder.process_tick("X", "NSE", 100, 5, day - timedelta(minutes=10)) is None
    assert builder.history("X") == [] and not builder._active
    builder.process_tick("X", "NSE", 100, 5, day + timedelta(minutes=1))
    assert builder.flush_due(day + timedelta(minutes=4)) == []
    done = builder.flush_due(day + timedelta(minutes=5, seconds=4))
    assert [b["timestamp"] for b in done] == [day]
    builder.process_tick("X", "NSE", 101, 5, day + timedelta(minutes=4, seconds=59))
    assert not builder._active


def test_first_bar_after_restart_at_the_open_is_kept():
    builder = CandleBuilder("5min")
    builder.reset_live_state(["X"])
    builder.process_tick("X", "NSE", 100, 5, DAYS[-1] + timedelta(seconds=1))
    assert len(builder.flush_due(DAYS[-1] + timedelta(minutes=6))) == 1



def test_engine_arbitration_chooses_stronger_aligned_candidate_and_suppresses_conflict():
    stamp = DAYS[-1]

    def make_signal(engine, side, score):
        return Signal("X", "NSE", engine, side, stamp, 100, 99, 100,
                      101, 102, 103, score, "A", 25, 30, 10, 1.5,
                      1.0, 1.2, 101, 100, 100.5, 80, [])

    squeeze = make_signal(SQUEEZE, "CALL", 75)
    relative = make_signal(RELATIVE, "CALL", 88)
    assert select_engine_candidate(squeeze, relative) is relative
    opposite = make_signal(RELATIVE, "PUT", 95)
    assert select_engine_candidate(squeeze, opposite) is None


def test_confirmed_choch_requires_close_beyond_protected_swing_and_buffer():
    opened = DAYS[-1]
    bars = []
    lows = [10.0, 9.8, 9.5, 9.7, 9.9, 9.8, 9.6]
    for i, low in enumerate(lows):
        bars.append(bar(opened + timedelta(minutes=5*i), 10.0, 10.5, low, 10.2))
    bars.append(bar(opened + timedelta(minutes=35), 9.4, 9.7, 9.2, 9.3))
    hit, level = find_choch_exit(bars, opened, "CALL", 1.0, buffer_atr=0.1)
    assert hit and level == 9.5


def test_choch_does_not_trigger_on_wick_only():
    opened = DAYS[-1]
    bars = []
    lows = [10.0, 9.8, 9.5, 9.7, 9.9, 9.8, 9.6]
    for i, low in enumerate(lows):
        bars.append(bar(opened + timedelta(minutes=5*i), 10.0, 10.5, low, 10.2))
    bars.append(bar(opened + timedelta(minutes=35), 9.4, 9.7, 9.2, 9.75))
    hit, _ = find_choch_exit(bars, opened, "CALL", 1.0, buffer_atr=0.1)
    assert not hit



def test_bearish_choch_uses_confirmed_lower_high_and_close_break():
    opened = DAYS[-1]
    bars = []
    highs = [10.0, 10.2, 10.5, 10.3, 10.1, 10.2, 10.4]
    for i, high in enumerate(highs):
        bars.append(bar(opened + timedelta(minutes=5*i), 10.0, high, 9.5, 9.8))
    bars.append(bar(opened + timedelta(minutes=35), 10.6, 10.8, 10.2, 10.7))
    hit, level = find_choch_exit(bars, opened, "PUT", 1.0, buffer_atr=0.1)
    assert hit and level == 10.5


def test_thirty_minute_progress_review_requires_both_weak_excursion_and_nonpositive_pnl():
    assert should_exit_no_progress(30, 0.4, 1.0, -0.1)
    assert not should_exit_no_progress(25, 0.4, 1.0, -0.1)
    assert not should_exit_no_progress(30, 0.6, 1.0, -0.1)
    assert not should_exit_no_progress(30, 0.4, 1.0, 0.1)

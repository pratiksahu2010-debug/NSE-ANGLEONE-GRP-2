"""Closed-candle OHLCV builder with rolling indicator history.

A boundary tick closes the prior candle before it is assigned to the new one.
All emitted candles are evaluated by the strategy; the builder never filters signals.
"""
from collections import defaultdict, deque
from datetime import datetime, time, timedelta
from typing import Optional
from zoneinfo import ZoneInfo

import numpy as np
import structlog

from config import settings


logger = structlog.get_logger(__name__)
IST = ZoneInfo(settings.timezone)


def _as_ist(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        # Feed timestamps without zone are assumed to be exchange local time.
        return ts.replace(tzinfo=IST)
    return ts.astimezone(IST)


def _bucket(ts: datetime, minutes: int = 30) -> str:
    minute = (ts.minute // minutes) * minutes
    return f"{ts.hour:02d}:{minute:02d}"


class CandleBuilder:
    def __init__(self, timeframe: str = "5min"):
        self.timeframe = timeframe
        self.minutes = {"1min": 1, "5min": 5, "15min": 15, "30min": 30, "1hour": 60}.get(timeframe, 5)
        self._active = {}
        self._history = defaultdict(lambda: deque(maxlen=1000))
        self._vwap = {}
        self._closed_until = {}
        self._last_emitted = {}
        self._skip_next_completed = set()

    def _start(self, key, symbol, exchange, ts, price, quantity):
        day = ts.date()
        vw = self._vwap.get(key)
        if vw is None or vw["day"] != day:
            vw = {"day": day, "pv": 0.0, "volume": 0.0}
            self._vwap[key] = vw
        return {
            "symbol": symbol, "exchange": exchange,
            "start": ts.replace(minute=(ts.minute // self.minutes) * self.minutes, second=0, microsecond=0),
            "open": price, "high": price, "low": price, "close": price,
            "volume": max(quantity, 0), "ticks": 1, "last_tick_ts": ts,
            "pv": price * max(quantity, 0), "v": max(quantity, 0),
            "day": day,
        }

    def reset_live_state(self, symbols, exchange: str = "NSE") -> None:
        """Discard in-flight bars and VWAP after a feed gap; REST history will reseed them."""
        for symbol in symbols:
            key = f"{str(symbol).upper()}|{exchange}"
            self._active.pop(key, None)
            self._vwap.pop(key, None)
            self._closed_until.pop(key, None)
            # The first interval after a reconnect may begin mid-candle. Never
            # emit that partial interval as a completed strategy candle.
            self._skip_next_completed.add(key)

    def seed_history(self, symbol: str, exchange: str, rows: list) -> int:
        """Seed historical completed OHLCV bars without generating historical alerts."""
        if not symbol: return 0
        key = f"{symbol}|{exchange}"
        history = self._history[key]
        existing = {bar.get("timestamp") for bar in history}
        # REST history can overlap the currently active in-memory candle after
        # reconnect/warm-up. That candle has already contributed live volume;
        # seeding it again would double-count session VWAP when it completes.
        active_state = self._active.get(key)
        active_start = active_state.get("start") if active_state else None
        now = datetime.now(IST)
        current_bucket = now.replace(minute=(now.minute // self.minutes) * self.minutes, second=0, microsecond=0)
        parsed = []
        for row in rows:
            try:
                if len(row) < 6: continue
                stamp = _as_ist(datetime.fromisoformat(str(row[0]).replace("Z", "+00:00")))
                start = stamp.replace(minute=(stamp.minute // self.minutes) * self.minutes, second=0, microsecond=0)
                # Do not seed the currently forming interval, even if the REST API returns it.
                if start in existing or start >= current_bucket or start == active_start: continue
                opn, high, low, close, volume = map(float, row[1:6])
                vals = (opn, high, low, close, volume)
                if not all(np.isfinite(v) for v in vals) or min(opn, high, low, close) <= 0 or volume < 0 or high < low: continue
                parsed.append({"symbol":symbol,"exchange":exchange,"timestamp":start,"open":opn,"high":high,
                               "low":low,"close":close,"volume":volume})
            except (TypeError, ValueError, IndexError, OverflowError):
                continue
        # Even when REST rows are duplicates, continue below to rebuild
        # today's VWAP after a feed resync (reset_live_state clears VWAP).
        if not parsed and not history:
            return 0
        merged = {bar["timestamp"]: dict(bar) for bar in history}
        for bar in parsed: merged[bar["timestamp"]] = bar
        ordered = sorted(merged.values(), key=lambda bar: bar["timestamp"])[-history.maxlen:]
        previous_close = None
        for bar in ordered:
            bar["true_range"] = max(bar["high"]-bar["low"],
                                    abs(bar["high"]-previous_close) if previous_close is not None else 0.0,
                                    abs(bar["low"]-previous_close) if previous_close is not None else 0.0)
            bar["candle_range"] = bar["high"]-bar["low"]
            rng = bar["candle_range"]
            bar["close_position_pct"] = ((bar["close"]-bar["low"])/rng*100.0) if rng else 50.0
            previous_close = bar["close"]
        history.clear()
        history.extend(ordered)
        today = now.date()
        # Rebuild session VWAP from each completed bar exactly once, then add
        # only the currently active (possibly partial) live candle. This also
        # repairs VWAP after reset_live_state(), even if REST returned duplicates.
        pv = 0.0
        volume = 0.0
        for bar in ordered:
            if bar["timestamp"].date() == today and bar["volume"] > 0:
                typical = (bar["high"] + bar["low"] + bar["close"]) / 3.0
                pv += typical * bar["volume"]
                volume += bar["volume"]
        # The active candle is intentionally excluded. Live VWAP advances
        # only when that candle completes, using typical price × volume.
        self._vwap[key] = {"day": today, "pv": pv, "volume": volume}
        if ordered: self._last_emitted[key] = ordered[-1]["timestamp"]
        logger.info("Merged historical completed candles",symbol=symbol,added=len(parsed),history_size=len(history))
        return len(parsed)

    def process_tick(self, symbol: str, exchange: str, price: float, quantity: int, timestamp: datetime) -> Optional[dict]:
        if not symbol or not np.isfinite(price) or price <= 0:
            return None
        ts = _as_ist(timestamp)
        quantity = max(int(quantity or 0), 0)
        key = f"{symbol}|{exchange}"
        interval_start = ts.replace(minute=(ts.minute // self.minutes) * self.minutes, second=0, microsecond=0)
        state = self._active.get(key)
        # Pre-open and post-close quotes must not enter candles, VWAP or volume.
        if not time(9, 15) <= ts.time() < time(15, 30):
            return None
        # A tick arriving after its bar was closed by the clock is discarded.
        if state is None and key in self._closed_until and interval_start <= self._closed_until[key]:
            return None
        # A feed that was listening from the opening seconds has a complete first bar.
        if state is None and interval_start.time() == time(9, 15) and (ts - interval_start).total_seconds() <= 5:
            self._skip_next_completed.discard(key)
        # Exchange packets can arrive late/out of order. Reject them before
        # either closing a bar or mutating OHLCV/VWAP state.
        if state is not None and ts < state["last_tick_ts"]:
            return None

        # Close old bar before touching it with the incoming boundary tick.
        if state is not None and interval_start > state["start"]:
            if key in self._skip_next_completed:
                self._skip_next_completed.discard(key)
                self._active[key] = self._start(key, symbol, exchange, ts, float(price), quantity)
                return None
            completed = self._complete(key, state)
            self._active[key] = self._start(key, symbol, exchange, ts, float(price), quantity)
            return completed

        if state is None:
            self._active[key] = self._start(key, symbol, exchange, ts, float(price), quantity)
            return None

        # Ignore out-of-order ticks that would corrupt OHLC.
        if ts < state["start"]:
            return None
        state["high"] = max(state["high"], float(price))
        state["low"] = min(state["low"], float(price))
        state["close"] = float(price)
        state["last_tick_ts"] = ts
        state["volume"] += quantity
        state["ticks"] += 1
        state["pv"] += float(price) * quantity
        state["v"] += quantity
        # VWAP is updated only when a bar completes, using typical price ×
        # completed-bar volume. This matches the historical seed calculation.
        return None

    def flush_due(self, now: datetime, grace_seconds: float = 3.0) -> list:
        """Close bars whose interval has ended, without waiting for the next tick."""
        now = _as_ist(now)
        done = []
        for key, state in list(self._active.items()):
            if now < state["start"] + timedelta(minutes=self.minutes, seconds=grace_seconds):
                continue
            del self._active[key]
            self._closed_until[key] = state["start"]
            if key in self._skip_next_completed:
                self._skip_next_completed.discard(key)
                continue
            done.append(self._complete(key, state))
        return done

    def history(self, symbol: str, exchange: str = "NSE") -> list:
        return list(self._history.get(f"{symbol}|{exchange}", ()))

    def _complete(self, key, state) -> dict:
        bars = self._history[key]
        bar = {name: state[name] for name in ("symbol", "exchange", "open", "high", "low", "close", "volume")}
        bar["timestamp"] = state["start"]
        bar["true_range"] = max(state["high"] - state["low"], abs(state["high"] - bars[-1]["close"]) if bars else 0.0, abs(state["low"] - bars[-1]["close"]) if bars else 0.0)
        bar["candle_range"] = state["high"] - state["low"]
        rng = bar["candle_range"]
        bar["close_position_pct"] = ((state["close"] - state["low"]) / rng * 100.0) if rng > 0 else 50.0

        vw = self._vwap.get(key)
        if vw is None or vw["day"] != state["day"]:
            vw = {"day": state["day"], "pv": 0.0, "volume": 0.0}
            self._vwap[key] = vw
        if state["volume"] > 0:
            typical_price = (state["high"] + state["low"] + state["close"]) / 3.0
            vw["pv"] += typical_price * state["volume"]
            vw["volume"] += state["volume"]
        bar["vwap"] = vw["pv"] / vw["volume"] if vw["volume"] > 0 else state["close"]

        bars.append(bar)
        self._last_emitted[key] = state["start"]
        logger.debug("Completed 5-minute candle", symbol=state["symbol"], timestamp=state["start"].isoformat())
        return bar


_builder = None


def get_candle_builder(timeframe: str = "5min") -> CandleBuilder:
    global _builder
    if _builder is None or _builder.timeframe != timeframe:
        _builder = CandleBuilder(timeframe)
    return _builder


def process_tick_to_candle(symbol: str, exchange: str, price: float, quantity: int, timestamp: datetime) -> Optional[dict]:
    return get_candle_builder(settings.ws_timeframe).process_tick(symbol, exchange, price, quantity, timestamp)

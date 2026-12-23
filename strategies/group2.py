"""Group 2: Volatility Squeeze Expansion (2A) and Relative Strength (2B).

Pure, non-repainting evaluation of completed 5-minute candles. Candle
``timestamp`` is the bar's start time. Signal-only: nothing here trades.
All thresholds are starting hypotheses from the specification and have not
been backtested.
"""
import math
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo

import numpy as np

from config import settings
from indicators.adx_di import calculate_adx
from indicators.atr import calculate_atr
from strategies.universe import BROAD_BENCHMARK, CONTEXT_INDICES, INDEX_SYMBOLS, SECTOR_OF

SQUEEZE = "SQUEEZE_EXPANSION"
RELATIVE = "RELATIVE_STRENGTH"
BAR = timedelta(minutes=5)
INDICATOR_WINDOW = 300  # bars; bounds CPU per evaluation on small instances


@dataclass
class Signal:
    symbol: str
    exchange: str
    engine_name: str
    signal_type: str  # CALL (long) or PUT (short)
    timestamp: datetime
    entry: float
    stop_loss: float
    breakout_level: float
    target_1: float
    target_2: float
    target_3: float
    score: int
    grade: str
    adx: float
    plus_di: float
    minus_di: float
    rvol: float
    atr: float
    true_range: float
    ema9: float
    ema21: float
    vwap: float
    close_position: float
    reasons: List[str] = field(default_factory=list)


def ema(values: np.ndarray, period: int) -> np.ndarray:
    out = np.empty(len(values))
    alpha = 2.0 / (period + 1)
    out[0] = values[0]
    for i in range(1, len(values)):
        out[i] = alpha * values[i] + (1 - alpha) * out[i - 1]
    return out


def time_of_day_rvol(bars: list) -> Optional[float]:
    """Last bar's volume against the same clock slot in earlier sessions."""
    last = bars[-1]
    slot, day = last["timestamp"].time(), last["timestamp"].date()
    prior = [b["volume"] for b in bars[:-1]
             if b["timestamp"].time() == slot and b["timestamp"].date() < day]
    prior = prior[-settings.rvol_sessions:]
    if len(prior) < settings.rvol_min_sessions:
        return None
    average = float(np.mean(prior))
    return float(last["volume"]) / average if average > 0 else None


class _Frame:
    """Indicator arrays for one symbol."""

    def __init__(self, bars: list):
        bars = bars[-INDICATOR_WINDOW:]
        self.bars = bars
        col = lambda name: np.asarray([b[name] for b in bars], dtype=float)
        self.o, self.h, self.l, self.c, self.v = map(col, ("open", "high", "low", "close", "volume"))
        self.atr = calculate_atr(self.h, self.l, self.c, 14)
        self.adx, self.pdi, self.mdi = calculate_adx(self.h, self.l, self.c, 14)
        self.ema9, self.ema21 = ema(self.c, 9), ema(self.c, 21)
        prev = np.concatenate(([self.c[0]], self.c[:-1]))
        self.tr = np.maximum(self.h - self.l, np.maximum(abs(self.h - prev), abs(self.l - prev)))
        day = bars[-1]["timestamp"].date()
        self.session = next((i for i, b in enumerate(bars) if b["timestamp"].date() == day), len(bars) - 1)
        s = self.session
        typical = (self.h[s:] + self.l[s:] + self.c[s:]) / 3.0
        volume = np.cumsum(self.v[s:])
        self.vwap = np.where(volume > 0, np.cumsum(typical * self.v[s:]) / np.where(volume > 0, volume, 1), self.c[s:])
        self.rvol = time_of_day_rvol(bars)
        rng = self.h[-1] - self.l[-1]
        self.close_pos = (self.c[-1] - self.l[-1]) / rng * 100.0 if rng > 0 else 50.0

    def recent_contiguous(self, count: int) -> bool:
        """No missing bars inside today's last ``count`` bars (feed-gap guard)."""
        tail = self.bars[max(self.session, len(self.bars) - count):]
        return all(b["timestamp"] - a["timestamp"] == BAR for a, b in zip(tail, tail[1:]))

    def room(self, entry: float, side: int) -> Optional[float]:
        """Distance to the nearest previous-day or earlier-today level ahead of entry."""
        s = self.session
        levels = []
        if s > 0:
            previous_day = self.bars[s - 1]["timestamp"].date()
            previous = [b for b in self.bars[:s] if b["timestamp"].date() == previous_day]
            levels += [max(b["high"] for b in previous), min(b["low"] for b in previous)]
        if len(self.bars) - 1 > s:
            levels += [float(self.h[s:-1].max()), float(self.l[s:-1].min())]
        ahead = [(level - entry) * side for level in levels if (level - entry) * side > 0]
        return min(ahead) if ahead else None


def select_engine_candidate(primary: Optional[Signal], secondary: Optional[Signal]) -> Optional[Signal]:
    """Resolve simultaneous candidates without fixed engine bias."""
    if primary is None:
        return secondary
    if secondary is None:
        return primary
    if primary.signal_type != secondary.signal_type:
        return None
    chosen = primary if primary.score >= secondary.score else secondary
    other_name = RELATIVE if chosen.engine_name == SQUEEZE else SQUEEZE
    chosen.reasons.append(f"Also qualifies on {other_name.lower().replace('_', ' ')}")
    return chosen


def _grade(score: int) -> str:
    return "A+" if score >= 90 else "A" if score >= 80 else "B"


def _finite(*values) -> bool:
    return all(v is not None and math.isfinite(float(v)) for v in values)


def _build(frame: _Frame, symbol: str, engine: str, side: int, level: float,
           stop: float, score: int, reasons: list) -> Optional[Signal]:
    entry, atr = float(frame.c[-1]), float(frame.atr[-1])
    risk = (entry - stop) * side
    if risk <= 0 or risk > settings.max_stop_atr * atr:
        return None  # invalid or excessive stop distance
    room = frame.room(entry, side)
    if room is not None and room < settings.min_room_r * risk:
        return None  # hard blocker: structure blocks even the first target
    score += 15 if room is None or room >= 2 * risk else 9
    if score < settings.min_signal_score:
        return None
    reasons.append("No prior level ahead" if room is None else f"Room to next level {room / risk:.1f}R")
    bar = frame.bars[-1]
    targets = [entry + side * risk * r for r in (1, 2, 3)]
    return Signal(
        symbol=symbol, exchange=str(bar.get("exchange", "NSE")), engine_name=engine,
        signal_type="CALL" if side > 0 else "PUT", timestamp=bar["timestamp"],
        entry=entry, stop_loss=float(stop), breakout_level=float(level),
        target_1=targets[0], target_2=targets[1], target_3=targets[2],
        score=int(score), grade=_grade(score),
        adx=float(frame.adx[-1]), plus_di=float(frame.pdi[-1]), minus_di=float(frame.mdi[-1]),
        rvol=float(frame.rvol or 0.0), atr=atr, true_range=float(frame.tr[-1]),
        ema9=float(frame.ema9[-1]), ema21=float(frame.ema21[-1]), vwap=float(frame.vwap[-1]),
        close_position=float(frame.close_pos), reasons=reasons,
    )


def squeeze_expansion(symbol: str, frame: _Frame) -> Optional[Signal]:
    """Engine 2A: compression ends and price releases from its range."""
    n, lookback = len(frame.c), settings.squeeze_percentile_lookback
    if n < lookback + 26 or n - 1 - frame.session < settings.squeeze_min_range_bars:
        return None
    if not frame.recent_contiguous(settings.squeeze_range_bars + 1):
        return None
    close = frame.c
    windows = np.lib.stride_tricks.sliding_window_view(close, 20)
    mean, std = windows.mean(axis=1), windows.std(axis=1)
    width = 4.0 * std / mean                      # aligned: width[i] ends at bar i+19
    middle = ema(close, 20)
    percentile, compressed = 100.0, False
    for index in range(n - 7, n - 1):             # six bars before the release
        w = index - 19
        history = width[max(0, w - lookback):w]
        rank = float((history < width[w]).mean() * 100.0)
        percentile = min(percentile, rank)
        inside_keltner = (std[w] * 2 < settings.keltner_multiplier * frame.atr[index]
                          and abs(mean[w] - middle[index]) <
                          settings.keltner_multiplier * frame.atr[index] - 2 * std[w])
        compressed = compressed or rank <= settings.squeeze_percentile or inside_keltner
    if not compressed:
        return None
    start = max(frame.session, n - 1 - settings.squeeze_range_bars)
    high, low = float(frame.h[start:n - 1].max()), float(frame.l[start:n - 1].min())
    side = 1 if close[-1] > high and close[-2] <= high else -1 if close[-1] < low and close[-2] >= low else 0
    if not side:
        return None
    level = high if side > 0 else low
    atr_prior, atr = float(frame.atr[-2]), float(frame.atr[-1])
    pdi, mdi, adx, adx_prior = frame.pdi[-1], frame.mdi[-1], frame.adx[-1], frame.adx[-2]
    if not _finite(atr_prior, atr, pdi, mdi, adx, adx_prior) or atr_prior <= 0:
        return None
    rng = float(frame.h[-1] - frame.l[-1])
    wick = (frame.h[-1] - max(frame.o[-1], close[-1])) if side > 0 else (min(frame.o[-1], close[-1]) - frame.l[-1])
    strength = frame.close_pos if side > 0 else 100.0 - frame.close_pos
    is_index = symbol in INDEX_SYMBOLS
    if (frame.tr[-1] < settings.squeeze_expansion_atr * atr_prior
            or (close[-1] - level) * side > settings.max_entry_extension_atr * atr_prior
            or (pdi - mdi) * side <= 0
            or (frame.ema9[-1] - frame.ema21[-1]) * side <= 0
            or strength < 70.0 or rng <= 0 or wick / rng > 0.3):
        return None
    if frame.rvol is None and not is_index:
        return None
    if frame.rvol is not None and frame.rvol < settings.rvol_threshold:
        return None
    score = 30 if percentile <= 10 else 25
    score += 8 + (4 if adx > adx_prior else 0) + (3 if (frame.ema9[-1] - frame.ema9[-2]) * side > 0 else 0)
    score += 0 if frame.rvol is None else 15 if frame.rvol >= 2.0 else 12
    score += 10 if frame.tr[-1] >= 1.5 * atr_prior else 7
    score += 15  # timing/data quality: fresh, contiguous completed candle
    stop = (low - 0.1 * atr) if side > 0 else (high + 0.1 * atr)
    if (close[-1] - stop) * side > settings.max_stop_atr * atr:
        stop = (high + low) / 2.0 - side * 0.1 * atr     # nearest valid compression boundary
    reasons = [
        f"Compression: bandwidth percentile {percentile:.0f}",
        f"Close {'above' if side > 0 else 'below'} compression {'high' if side > 0 else 'low'} {level:.2f}",
        f"Range expanded to {frame.tr[-1] / atr_prior:.2f}x ATR",
        "Index: volume participation not available" if frame.rvol is None else f"RVOL {frame.rvol:.2f} (time of day)",
        f"DI {pdi:.0f}/{mdi:.0f}, ADX {adx:.0f} {'rising' if adx > adx_prior else 'flat'}",
    ]
    return _build(frame, symbol, SQUEEZE, side, level, stop, score, reasons)


def _returns(frame: _Frame, other: list, bars_back: int):
    """(stock %, benchmark %) over the same timestamps, or None if not synchronised."""
    if len(frame.bars) <= bars_back:
        return None
    lookup = {b["timestamp"]: b["close"] for b in other[-INDICATOR_WINDOW:]}
    now, then = frame.bars[-1]["timestamp"], frame.bars[-1 - bars_back]["timestamp"]
    if now not in lookup or then not in lookup or then.date() != now.date():
        return None
    return ((frame.c[-1] / frame.c[-1 - bars_back] - 1) * 100,
            (lookup[now] / lookup[then] - 1) * 100)


def relative_strength(symbol: str, frame: _Frame, rank: float,
                      broad: list, sector: Optional[list]) -> Optional[Signal]:
    """Engine 2B: a leader/laggard that also prints its own structure trigger."""
    n, w = len(frame.c), settings.rs_window_bars
    if n < 60 or n - 1 - frame.session < w or not frame.recent_contiguous(w + 1):
        return None
    side = 1 if rank >= settings.rs_rank_percentile else -1 if rank <= 100 - settings.rs_rank_percentile else 0
    if not side:
        return None
    reference = sector or broad
    short = _returns(frame, reference, w)
    session = _returns(frame, reference, n - 1 - frame.session)
    market = _returns(frame, broad, w)
    one_bar = _returns(frame, reference, 1)
    ratio_back = _returns(frame, reference, 3)
    if not all((short, session, market, one_bar, ratio_back)):
        return None
    lead = (short[0] - short[1]) * side
    if (lead <= 0 or (session[0] - session[1]) * side <= 0
            or (ratio_back[0] - ratio_back[1]) * side <= 0      # RS ratio still trending
            or (one_bar[0] - one_bar[1]) * side > 0.6 * lead):  # one-candle spike
        return None
    close, atr = frame.c, float(frame.atr[-1])
    pdi, mdi, adx, adx_prior = frame.pdi[-1], frame.mdi[-1], frame.adx[-1], frame.adx[-2]
    if not _finite(atr, pdi, mdi, adx, adx_prior) or atr <= 0 or len(frame.vwap) < 4:
        return None
    vwap = float(frame.vwap[-1])
    if (close[-1] - vwap) * side <= 0 or (vwap - frame.vwap[-4]) * side <= 0:
        return None
    if (frame.ema9[-1] - frame.ema21[-1]) * side <= 0 or abs(close[-1] - vwap) > settings.rs_max_vwap_atr * atr:
        return None
    if side > 0:
        level = float(frame.h[-4:-1].max())
        fresh = close[-1] > level and close[-2] <= frame.h[-5:-2].max()
        structure = frame.l[-4:-1].min() > frame.l[-7:-4].min()     # higher low
        swing = float(frame.l[-4:].min())
    else:
        level = float(frame.l[-4:-1].min())
        fresh = close[-1] < level and close[-2] >= frame.l[-5:-2].min()
        structure = frame.h[-4:-1].max() < frame.h[-7:-4].max()     # lower high
        swing = float(frame.h[-4:].max())
    if not (fresh and structure) or frame.rvol is None or frame.rvol < settings.rs_rvol_min:
        return None
    stop = swing - side * 0.1 * atr
    if (close[-1] - stop) * side < 0.3 * atr:
        stop = float(close[-1]) - side * 0.3 * atr
    broad_ok = (market[0] - market[1]) * side > 0
    score = 22 + (8 if rank >= 90 or rank <= 10 else 4)
    score += 8 + (4 if (pdi - mdi) * side > 0 else 0) + (3 if adx > adx_prior else 0)
    score += 15 if frame.rvol >= 1.5 else 11
    score += 10 if frame.tr[-1] >= atr else 6
    score += (15 if broad_ok else 10) if sector else 8
    reasons = [
        f"Relative rank {rank:.0f}th percentile",
        f"{w * 5}m lead {lead:+.2f}% vs {'sector' if sector else 'NIFTY (no sector index)'}",
        f"Also {'leads' if broad_ok else 'does not lead'} NIFTY",
        f"Broke local {'high' if side > 0 else 'low'} {level:.2f} after a {'higher low' if side > 0 else 'lower high'}",
        f"VWAP {vwap:.2f} {'rising' if side > 0 else 'falling'}, RVOL {frame.rvol:.2f}",
    ]
    return _build(frame, symbol, RELATIVE, side, level, stop, score, reasons)


class Group2Strategy:
    """Runs both engines for one closed 5-minute bucket, with event ownership."""

    def __init__(self):
        self._last_alert: Dict[tuple, datetime] = {}

    def evaluate_bucket(self, timestamp: datetime, histories: Dict[str, list],
                        now: Optional[datetime] = None) -> List[Signal]:
        """``histories`` maps eligible (seeded) symbols to completed bars, oldest first."""
        tz = ZoneInfo(settings.timezone)
        now = now or datetime.now(tz)
        if not settings.core_signal_start <= timestamp.astimezone(tz).time() <= settings.core_signal_end:
            return []
        if (now - (timestamp + BAR)).total_seconds() > settings.max_signal_delay_seconds:
            return []  # stale data must never alert
        current = {s: h for s, h in histories.items() if h and h[-1]["timestamp"] == timestamp}
        broad = current.get(BROAD_BENCHMARK)
        ranks = self._ranks(current, broad)
        signals = []
        for symbol, history in current.items():
            if symbol in CONTEXT_INDICES or len(history) < 60:
                continue
            frame = _Frame(history)
            primary = squeeze_expansion(symbol, frame)
            secondary = None
            if symbol in ranks:
                secondary = relative_strength(symbol, frame, ranks[symbol], broad,
                                              current.get(SECTOR_OF.get(symbol)))
            chosen = select_engine_candidate(primary, secondary)
            if chosen is None:
                continue
            key = (symbol, chosen.signal_type)
            last = self._last_alert.get(key)
            if last is not None and timestamp - last <= BAR * settings.signal_cooldown_candles:
                continue
            self._last_alert[key] = timestamp
            signals.append(chosen)
        return sorted(signals, key=lambda s: -s.score)

    def release_signal(self, signal: Signal) -> None:
        """Free the cooldown slot after a failed database write."""
        key = (signal.symbol, signal.signal_type)
        if self._last_alert.get(key) == signal.timestamp:
            del self._last_alert[key]

    @staticmethod
    def _ranks(current: Dict[str, list], broad: Optional[list]) -> Dict[str, float]:
        """Percentile (0-100) of each stock's window return over identical timestamps."""
        w = settings.rs_window_bars
        if not broad or len(broad) <= w:
            return {}
        start = broad[-1 - w]["timestamp"]
        moves = {}
        for symbol, history in current.items():
            if symbol in INDEX_SYMBOLS or symbol in CONTEXT_INDICES or len(history) <= w:
                continue
            if history[-1 - w]["timestamp"] == start and start.date() == history[-1]["timestamp"].date():
                moves[symbol] = history[-1]["close"] / history[-1 - w]["close"] - 1
        if len(moves) < settings.rs_min_peers:
            return {}
        values = np.sort(np.asarray(list(moves.values())))
        return {s: float(np.searchsorted(values, m, side="right")) / len(values) * 100 for s, m in moves.items()}

"""Confirmed 5-minute market-structure exits for 30-60 minute signal outcomes.

Only completed bars are consumed. The newest candle is evaluated against a
swing already confirmed by earlier bars, preventing look-ahead.
"""
from datetime import datetime
from typing import Optional


def find_choch_exit(
    bars: list,
    opened_at: Optional[datetime],
    signal_type: str,
    atr: float,
    buffer_atr: float = 0.1,
    left: int = 2,
    right: int = 2,
):
    """Return (exit, protected_swing) when a completed close confirms CHoCH.

    Bullish trades protect the latest confirmed pivot low; bearish trades
    protect the latest confirmed pivot high. A wick alone never triggers.
    The pivot must have formed after the outcome entry time.
    """
    if opened_at is None or atr is None or atr <= 0 or len(bars) < left + right + 2:
        return False, None
    # The current candle can test the level but cannot confirm its own pivot.
    confirmed = bars[:-1]
    current = bars[-1]
    bullish = str(signal_type).upper() == "CALL"
    candidates = []
    for i in range(left, len(confirmed) - right):
        stamp = confirmed[i].get("timestamp")
        if stamp is None or stamp <= opened_at:
            continue
        if bullish:
            value = float(confirmed[i]["low"])
            neighbours = [float(b["low"]) for b in confirmed[i-left:i] + confirmed[i+1:i+right+1]]
            is_pivot = value < min(neighbours)
        else:
            value = float(confirmed[i]["high"])
            neighbours = [float(b["high"]) for b in confirmed[i-left:i] + confirmed[i+1:i+right+1]]
            is_pivot = value > max(neighbours)
        if is_pivot:
            candidates.append(value)
    if not candidates:
        return False, None
    protected = candidates[-1]
    close = float(current["close"])
    buffer = float(atr) * max(0.0, float(buffer_atr))
    broken = close < protected - buffer if bullish else close > protected + buffer
    return bool(broken), protected



def should_exit_no_progress(elapsed_minutes: float, mfe: float, risk: float,
                            unrealized_pnl: float, review_minutes: int = 30,
                            required_mfe_r: float = 0.5) -> bool:
    """Exit only after the review time if excursion is weak and trade is not green."""
    if risk <= 0:
        return False
    return (
        elapsed_minutes >= review_minutes
        and mfe / risk < required_mfe_r
        and unrealized_pnl <= 0
    )

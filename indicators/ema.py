"""
EMA Indicator Module - Exponential Moving Average calculations.

Implements EMA 9 and EMA 21 for NSE F&O momentum signal detection.
Uses efficient recursive calculation suitable for streaming data.
"""

import numpy as np
from typing import Optional, Tuple


def calculate_ema(prices: np.ndarray, period: int) -> np.ndarray:
    """Calculate Exponential Moving Average using NumPy.

    Uses the standard EMA formula: EMA_t = (price_t * k) + (EMA_{t-1} * (1 - k))
    where k = 2 / (period + 1)

    Args:
        prices: Array of price data
        period: EMA period (e.g., 9 or 21)

    Returns:
        EMA values array (same length as input, NaN for initial periods)
    """
    if len(prices) < period:
        return np.full(len(prices), np.nan)

    # Smoothing constant
    k = 2.0 / (period + 1)

    # Initialize with SMA for first EMA value
    ema = np.full(len(prices), np.nan)
    ema[period - 1] = np.mean(prices[:period])

    # Recursive EMA calculation
    for i in range(period, len(prices)):
        ema[i] = (prices[i] * k) + (ema[i - 1] * (1 - k))

    return ema


def calculate_ema_from_latest(
    new_price: float,
    previous_ema: float,
    period: int,
) -> float:
    """Calculate EMA incrementally from a new price.

    More efficient for streaming/WebSocket data where we only get new ticks.

    Args:
        new_price: Latest price tick
        previous_ema: EMA value from previous candle/bar
        period: EMA period

    Returns:
        Updated EMA value
    """
    k = 2.0 / (period + 1)
    return (new_price * k) + (previous_ema * (1 - k))


def get_ema_values(
    prices: np.ndarray,
    fast_period: int = 9,
    slow_period: int = 21,
) -> Tuple[Optional[float], Optional[float]]:
    """Get the latest EMA9 and EMA21 values from price array.

    Args:
        prices: Array of closing prices
        fast_period: Fast EMA period (default 9)
        slow_period: Slow EMA period (default 21)

    Returns:
        Tuple of (ema_fast, ema_slow) with latest values, or (None, None) if insufficient data
    """
    if len(prices) < max(fast_period, slow_period):
        return None, None

    ema_fast = calculate_ema(prices, fast_period)
    ema_slow = calculate_ema(prices, slow_period)

    # Return latest values
    return float(ema_fast[-1]), float(ema_slow[-1])


def check_ema_alignment(
    ema_fast: float,
    ema_slow: float,
    fast_period: int = 9,
    slow_period: int = 21,
    direction: str = "bullish",
) -> bool:
    """Check if EMAs are aligned according to signal direction.

    Args:
        ema_fast: Latest fast EMA value
        ema_slow: Latest slow EMA value
        fast_period: Fast EMA period
        slow_period: Slow EMA period
        direction: "bullish" (EMA9 > EMA21) or "bearish" (EMA9 < EMA21)

    Returns:
        True if EMAs are aligned with the specified direction
    """
    if ema_fast is None or ema_slow is None:
        return False

    if direction == "bullish":
        return ema_fast > ema_slow
    elif direction == "bearish":
        return ema_fast < ema_slow
    else:
        return ema_fast != ema_slow  # Any alignment


# Price helper for typical price ( (high + low + close) / 3 )
def typical_price(high: float, low: float, close: float) -> float:
    """Calculate typical price for EMA or other indicators.

    Typical Price = (High + Low + Close) / 3

    Args:
        high: High price
        low: Low price
        close: Close price

    Returns:
        Typical price value
    """
    return (high + low + close) / 3.0
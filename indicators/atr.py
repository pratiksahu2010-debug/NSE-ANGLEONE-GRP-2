"""
ATR Indicator Module - Average True Range calculations.

Implements ATR 14 for NSE F&O momentum signal detection.
Critical for ATR-based stop losses, target calculations, and
momentum explosion volatility filters.
"""

import numpy as np
from typing import Optional, Tuple


def calculate_true_range(
    high: float,
    low: float,
    close: float,
    prev_close: float,
) -> float:
    """Calculate True Range for a single period.

    TR = max(
        High - Low,
        |High - Previous Close|,
        |Low - Previous Close|
    )

    Args:
        high: Current period high
        low: Current period low
        close: Current period close
        prev_close: Previous period close

    Returns:
        True Range value
    """
    tr1 = high - low
    tr2 = abs(high - prev_close)
    tr3 = abs(low - prev_close)
    return max(tr1, tr2, tr3)


def calculate_atr(
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    period: int = 14,
) -> np.ndarray:
    """Calculate Average True Range using Wilder's smoothing method.

    Args:
        highs: Array of high prices
        lows: Array of low prices
        closes: Array of close prices
        period: ATR period (default 14)

    Returns:
        ATR values array (NaN for first period-1 values)
    """
    if len(highs) < period:
        return np.full(len(highs), np.nan)

    # Calculate True Range for each period
    tr_values = np.zeros(len(highs))

    # First TR uses the first close as prev_close (or close[0])
    tr_values[0] = calculate_true_range(
        highs[0], lows[0], closes[0], closes[0]
    )

    for i in range(1, len(highs)):
        tr_values[i] = calculate_true_range(
            highs[i], lows[i], closes[i], closes[i - 1]
        )

    # Initialize ATR with simple mean of first `period` TR values
    atr = np.full(len(highs), np.nan)
    atr[period - 1] = np.mean(tr_values[:period])

    # Wilder's smoothing (exponential moving average with alpha = 1/period)
    alpha = 1.0 / period

    for i in range(period, len(highs)):
        atr[i] = (atr[i - 1] * (1 - alpha)) + (tr_values[i] * alpha)

    return atr


def get_latest_atr(
    high: float,
    low: float,
    close: float,
    prev_close: float,
    atr_values: Optional[np.ndarray] = None,
    atr_period: int = 14,
) -> float:
    """Get latest ATR value.

    For streaming data, if we have historical ATR values, use the latest.
    Otherwise, calculate ATR from scratch for the current period.

    Args:
        high: Current period high
        low: Current period low
        close: Current period close
        prev_close: Previous period close
        atr_values: Historical ATR values (optional, for incremental update)
        atr_period: ATR period

    Returns:
        Latest ATR value
    """
    # Calculate True Range for current period
    tr = calculate_true_range(high, low, close, prev_close)

    if atr_values is None or len(atr_values) == 0:
        # Return TR as ATR if no history available (conservative)
        return tr

    # Use the last ATR value and apply Wilder's smoothing
    last_atr = atr_values[-1]
    alpha = 1.0 / atr_period
    latest_atr = (last_atr * (1 - alpha)) + (tr * alpha)

    return latest_atr


def check_atr_expansion(
    true_range: float,
    atr_value: float,
    multiplier: float,
) -> bool:
    """Check if True Range indicates ATR expansion.

    Args:
        true_range: Current candle's True Range
        atr_value: Current ATR14 value
        multiplier: Multiplier threshold (1.2 for Grade B, 1.5 for Grade A)

    Returns:
        True if TR >= multiplier × ATR14
    """
    if atr_value is None or atr_value == 0:
        return False

    return true_range >= (multiplier * atr_value)


def calculate_atr_based_stop_loss(
    entry_price: float,
    atr_value: float,
    sl_multiplier: float = 1.5,
    direction: str = "long",
) -> Tuple[float, float]:
    """Calculate ATR-based stop loss and target levels.

    For long (CALL) positions:
    - Stop Loss: entry - (sl_multiplier × ATR)
    - Target 1: entry + (1.5 × ATR) for 1:1.5 risk:reward
    - Target 2: entry + (2.0 × ATR) for 1:2.0 risk:reward

    For short (PUT) positions:
    - Stop Loss: entry + (sl_multiplier × ATR)
    - Target 1: entry - (1.5 × ATR) for 1:1.5 risk:reward
    - Target 2: entry - (2.0 × ATR) for 1:2.0 risk:reward

    Args:
        entry_price: Entry price
        atr_value: ATR14 value
        sl_multiplier: Stop loss ATR multiplier (default 1.5)
        direction: "long" for CALL, "short" for PUT

    Returns:
        Tuple of (stop_loss, target_1, target_2)
    """
    if atr_value is None or atr_value <= 0:
        # Fallback: use small fixed value
        atr_value = 0.01

    if direction == "long":
        sl = entry_price - (sl_multiplier * atr_value)
        tr1 = entry_price + (1.5 * atr_value)  # 1:1.5 R:R
        tr2 = entry_price + (2.0 * atr_value)  # 1:2.0 R:R
    else:  # short
        sl = entry_price + (sl_multiplier * atr_value)
        tr1 = entry_price - (1.5 * atr_value)  # 1:1.5 R:R
        tr2 = entry_price - (2.0 * atr_value)  # 1:2.0 R:R

    return sl, tr1, tr2
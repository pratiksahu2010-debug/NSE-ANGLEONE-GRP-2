"""
ADX/DI Indicator Module - Average Directional Index and Directional Indicators.

Implements ADX 14 + +DI and -DI for NSE F&O momentum signal detection.
Critical for identifying trend strength and directional confirmation.
"""

import numpy as np
from typing import Tuple, Optional


def calculate_plus_dm(high: float, prev_high: float, low: float, prev_low: float) -> float:
    """Calculate +Directional Movement (+DM).

    +DM = Current High - Previous High (if positive, else 0)

    Args:
        high: Current period high
        prev_high: Previous period high
        low: Current period low
        prev_low: Previous period low

    Returns:
        +DM value (0 if negative)
    """
    plus_dm = high - prev_high
    return max(plus_dm, 0)


def calculate_minus_dm(high: float, prev_high: float, low: float, prev_low: float) -> float:
    """Calculate -Directional Movement (-DM).

    -DM = Previous Low - Current Low (if positive, else 0)

    Args:
        high: Current period high
        prev_high: Previous period high
        low: Current period low
        prev_low: Previous period low

    Returns:
        -DM value (0 if negative)
    """
    minus_dm = prev_low - low
    return max(minus_dm, 0)


def calculate_tr(high: float, low: float, close: float, prev_close: float) -> float:
    """Calculate True Range (TR).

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


def calculate_adx(
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    period: int = 14,
) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Calculate Wilder ADX and directional indicators from OHLC arrays.

    DI values begin after the initial period of directional movement/TR.
    ADX is seeded from the mean of period DX values and is therefore not
    available until 2*period completed bars (no premature unstable ADX).
    """
    highs = np.asarray(highs, dtype=float)
    lows = np.asarray(lows, dtype=float)
    closes = np.asarray(closes, dtype=float)
    n = len(highs)
    adx = np.full(n, np.nan)
    plus_di = np.full(n, np.nan)
    minus_di = np.full(n, np.nan)
    if period < 1 or len(lows) != n or len(closes) != n or n < period + 1:
        return adx, plus_di, minus_di

    plus_dm = np.zeros(n, dtype=float)
    minus_dm = np.zeros(n, dtype=float)
    tr = np.zeros(n, dtype=float)

    for i in range(1, n):
        up_move = highs[i] - highs[i - 1]
        down_move = lows[i - 1] - lows[i]
        plus_dm[i] = up_move if up_move > down_move and up_move > 0 else 0.0
        minus_dm[i] = down_move if down_move > up_move and down_move > 0 else 0.0
        tr[i] = max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i] - closes[i - 1]),
        )

    # Wilder seed sums use observations 1..period (first bar has no DM/TR prev).
    smooth_plus = float(np.sum(plus_dm[1:period + 1]))
    smooth_minus = float(np.sum(minus_dm[1:period + 1]))
    smooth_tr = float(np.sum(tr[1:period + 1]))

    if smooth_tr > 0:
        plus_di[period] = 100.0 * smooth_plus / smooth_tr
        minus_di[period] = 100.0 * smooth_minus / smooth_tr

    dx = np.full(n, np.nan)
    denominator = plus_di[period] + minus_di[period]
    if np.isfinite(denominator) and denominator > 0:
        dx[period] = 100.0 * abs(plus_di[period] - minus_di[period]) / denominator

    for i in range(period + 1, n):
        smooth_plus = smooth_plus - (smooth_plus / period) + plus_dm[i]
        smooth_minus = smooth_minus - (smooth_minus / period) + minus_dm[i]
        smooth_tr = smooth_tr - (smooth_tr / period) + tr[i]
        if smooth_tr > 0:
            plus_di[i] = 100.0 * smooth_plus / smooth_tr
            minus_di[i] = 100.0 * smooth_minus / smooth_tr
            denominator = plus_di[i] + minus_di[i]
            if denominator > 0:
                dx[i] = 100.0 * abs(plus_di[i] - minus_di[i]) / denominator

    adx_seed_index = (2 * period) - 1
    if n <= adx_seed_index:
        return adx, plus_di, minus_di

    seed_dx = dx[period:period * 2]
    if len(seed_dx) != period or not np.all(np.isfinite(seed_dx)):
        return adx, plus_di, minus_di

    adx[adx_seed_index] = float(np.mean(seed_dx))
    for i in range(adx_seed_index + 1, n):
        if np.isfinite(dx[i]) and np.isfinite(adx[i - 1]):
            adx[i] = ((adx[i - 1] * (period - 1)) + dx[i]) / period

    return adx, plus_di, minus_di


def get_adx_di_values(
    high: float,
    low: float,
    close: float,
    prev_high: float,
    prev_low: float,
    prev_close: float,
    period: int = 14,
) -> Tuple[Optional[float], Optional[float], Optional[float]]:
    """Get latest ADX, +DI, -DI values from single bar (streaming).

    For streaming/WebSocket data, this calculates the incremental update.

    Args:
        high: Current high
        low: Current low
        close: Current close
        prev_high: Previous high
        prev_low: Previous low
        prev_close: Previous close
        period: ADX period

    Returns:
        Tuple of (adx, plus_di, minus_di) or (None, None, None) if insufficient
    """
    # For single-bar streaming, we need accumulated data
    # This is a simplified calculation suitable for periodic candle completion
    # In production, maintain running sums

    # Calculate +DM and -DM for this candle
    plus_dm = calculate_plus_dm(high, prev_high, low, prev_low)
    minus_dm = calculate_minus_dm(high, prev_high, low, prev_low)

    # Calculate TR for this candle
    tr = calculate_tr(high, low, close, prev_close)

    # For a proper calculation we need accumulated Wilder's smoothing
    # Return None for streaming single-bar case - use full array instead
    return None, None, None


def check_adx_trend(
    adx_current: float,
    adx_previous: float,
    threshold: float,
    is_rising: bool = True,
) -> bool:
    """Check ADX trend conditions for signal qualification.

    Args:
        adx_current: Current ADX value
        adx_previous: Previous ADX value (completed candle)
        threshold: ADX threshold (22 for Grade B, 25 for Grade A)
        is_rising: Whether ADX should be rising (True) or falling (False)

    Returns:
        True if ADX meets trend conditions
    """
    if adx_current is None or adx_previous is None:
        return False

    if is_rising:
        return adx_current >= threshold and adx_current > adx_previous
    else:
        return adx_current <= threshold and adx_current < adx_previous


def check_di_direction(
    plus_di: float,
    minus_di: float,
    direction: str = "bullish",
) -> bool:
    """Check directional indicator agreement.

    Args:
        plus_di: +DI value
        minus_di: -DI value
        direction: "bullish" (+DI > -DI) or "bearish" (+DI < -DI)

    Returns:
        True if DI direction matches the specified trend
    """
    if plus_di is None or minus_di is None:
        return False

    if direction == "bullish":
        return plus_di > minus_di
    elif direction == "bearish":
        return plus_di < minus_di
    else:
        return plus_di != minus_di
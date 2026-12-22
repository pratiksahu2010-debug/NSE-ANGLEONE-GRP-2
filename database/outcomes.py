"""Pure outcome resolution for closed underlying candles."""

def resolve_signal_exit(signal_type, open_price, high, low, stop_loss, target_1, target_2):
    """Resolve an exit with opening-gap fills and conservative intrabar ordering.

    If SL and a target are both touched inside one candle, SL is assumed first.
    Target 2 is credited only when the candle opens beyond it; intrabar target
    touches are conservatively recorded as TP1 because the path is unknown.
    """
    is_call = str(signal_type).upper() == "CALL"
    opn, high, low = float(open_price), float(high), float(low)
    sl, t1, t2 = float(stop_loss), float(target_1), float(target_2)
    if (opn <= sl if is_call else opn >= sl): return "SL", opn
    if (opn >= t2 if is_call else opn <= t2): return "TP2", opn
    if (opn >= t1 if is_call else opn <= t1): return "TP1", opn
    stop_hit = low <= sl if is_call else high >= sl
    target1_hit = high >= t1 if is_call else low <= t1
    if stop_hit: return "SL", sl
    if target1_hit: return "TP1", t1
    return None, None
"""Benchmark and sector mapping for Engine 2B.

Context indices are subscribed and seeded for comparison only; they never
produce alerts. Stocks without a mapping are compared with NIFTY alone and
score lower for it. Review this map when index constituents change.
"""
BROAD_BENCHMARK = "NIFTY"

INDEX_SYMBOLS = frozenset({"NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "NIFTYNXT50"})

# canonical name -> accepted instrument-master names (normalised: alphanumeric, upper case)
CONTEXT_INDICES = {
    "NIFTYIT": {"NIFTYIT"},
    "NIFTYAUTO": {"NIFTYAUTO"},
    "NIFTYPHARMA": {"NIFTYPHARMA"},
    "NIFTYFMCG": {"NIFTYFMCG"},
    "NIFTYMETAL": {"NIFTYMETAL"},
    "NIFTYENERGY": {"NIFTYENERGY"},
    "NIFTYREALTY": {"NIFTYREALTY"},
    "NIFTYPSUBANK": {"NIFTYPSUBANK"},
}

_SECTORS = {
    "BANKNIFTY": "HDFCBANK ICICIBANK KOTAKBANK AXISBANK",
    "NIFTYPSUBANK": "SBIN PNB BANKBARODA UNIONBANK",
    "FINNIFTY": "BAJFINANCE BAJAJFINSV SHRIRAMFIN CHOLAFIN MUTHOOTFIN SBILIFE LICI PFC JIOFIN",
    "NIFTYIT": "TCS INFY HCLTECH WIPRO TECHM",
    "NIFTYAUTO": "M&M MARUTI TVSMOTOR MOTHERSON",
    "NIFTYPHARMA": "SUNPHARMA DIVISLAB TORNTPHARM",
    "NIFTYFMCG": "HINDUNILVR ITC BRITANNIA MARICO VBL",
    "NIFTYMETAL": "HINDALCO TATASTEEL JSWSTEEL HINDZINC",
    "NIFTYENERGY": "RELIANCE NTPC ONGC POWERGRID COALINDIA IOC BPCL GAIL TATAPOWER ADANIGREEN ADANIENSOL",
    "NIFTYREALTY": "DLF",
}

SECTOR_OF = {stock: index for index, names in _SECTORS.items() for stock in names.split()}

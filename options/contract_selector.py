"""Angel One NSE F&O contract lookup using one cached instrument-master snapshot.

The bot calculates its signal from the NSE underlying. This module only maps that
signal to the nearest-expiry, nearest-ATM NFO option contract; it never places orders.
"""
from datetime import date, datetime
from zoneinfo import ZoneInfo
from typing import Optional

import requests

SCRIP_MASTER_URL = "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json"


INDEX_ALIASES = {
    "NIFTY": {"NIFTY", "NIFTY50", "NIFTY 50"},
    "BANKNIFTY": {"BANKNIFTY", "NIFTYBANK", "NIFTY BANK"},
    "FINNIFTY": {"FINNIFTY", "NIFTYFINSERVICE", "NIFTY FIN SERVICE", "NIFTYFINANCIALSERVICES"},
    "MIDCPNIFTY": {"MIDCPNIFTY", "NIFTYMIDSELECT", "NIFTY MID SELECT", "NIFTYMIDCAPSELECT"},
    "NIFTYNXT50": {"NIFTYNXT50", "NIFTYNEXT50", "NIFTY NEXT 50"},
}


def normalize_instrument_name(value) -> str:
    return "".join(ch for ch in str(value or "").upper() if ch.isalnum())


STOCK_ALIASES = {
    "CUMMINS": "CUMMINSIND",
}


def canonical_underlying(value: str) -> str:
    normalized = normalize_instrument_name(value)
    for canonical, aliases in INDEX_ALIASES.items():
        if normalized in {normalize_instrument_name(alias) for alias in aliases}:
            return canonical
    if normalized in STOCK_ALIASES:
        return STOCK_ALIASES[normalized]
    return str(value or "").strip().upper()


def parse_expiry(value: str) -> Optional[date]:
    text = str(value or "").strip().upper()
    for fmt in ("%d%b%Y", "%Y-%m-%d", "%d-%b-%Y", "%d/%m/%Y"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            pass
    return None


def normalize_strike(value) -> Optional[float]:
    try:
        strike = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if strike > 100000:
        strike /= 100.0
    return strike if strike > 0 else None


class AngelOneOptionSelector:
    def __init__(self, api=None, master_rows=None):
        self.api = api
        self._master = master_rows

    def _load_master(self):
        if self._master is None:
            response = requests.get(SCRIP_MASTER_URL, timeout=20)
            response.raise_for_status()
            rows = response.json()
            if not isinstance(rows, list) or not rows:
                raise RuntimeError("Angel One scrip master response is not a non-empty list")
            self._master = rows
        return self._master

    def select(self, underlying: str, direction: str, spot: float) -> Optional[dict]:
        name = canonical_underlying(underlying)
        aliases = INDEX_ALIASES.get(name, {name})
        normalized_aliases = {normalize_instrument_name(alias) for alias in aliases}
        direction = str(direction or "").strip().upper()
        if direction not in {"CALL", "PUT"}:
            return None
        side = "CE" if direction == "CALL" else "PE"
        try:
            spot = float(spot)
        except (TypeError, ValueError, OverflowError):
            return None
        if not name or spot <= 0:
            return None

        today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
        candidates = []
        for row in self._load_master():
            if str(row.get("exch_seg", "")).upper() != "NFO":
                continue
            if normalize_instrument_name(row.get("name")) not in normalized_aliases:
                continue
            if str(row.get("instrumenttype", "")).upper() not in {"OPTIDX", "OPTSTK"}:
                continue
            trading_symbol = str(row.get("symbol", row.get("tradingsymbol", ""))).strip().upper()
            if not trading_symbol.endswith(side):
                continue
            expiry = parse_expiry(row.get("expiry"))
            try:
                strike = float(row.get("strike")) / 100.0  # scrip master strikes are always in paise
            except (TypeError, ValueError):
                continue
            token = str(row.get("token", row.get("symboltoken", ""))).strip()
            if expiry is None or expiry < today or strike <= 0 or not token:
                continue
            candidates.append((expiry, abs(strike - spot), strike, trading_symbol, token, row))

        if not candidates:
            return None

        # Prefer the nearest valid expiry, then the strike closest to spot.
        expiry_date = min(item[0] for item in candidates)
        expiry_candidates = [item for item in candidates if item[0] == expiry_date]
        chosen = min(expiry_candidates, key=lambda item: (item[1], item[2], item[3]))
        _, _, chosen_strike, trading_symbol, token, row = chosen
        try:
            lot_size = int(float(row.get("lotsize") or 0))
        except (TypeError, ValueError, OverflowError):
            lot_size = 0

        # The public master does not contain reliable live liquidity or premium.
        # Avoid Greeks/LTP REST calls for every alert and label this as a suggestion.
        return {
            "underlying": name,
            "exchange": "NFO",
            "trading_symbol": trading_symbol,
            "token": token,
            "expiry": expiry_date.isoformat(),
            "strike": chosen_strike,
            "option_type": side,
            "lot_size": lot_size,
            "liquidity_confirmed": False,
            "selection_method": "nearest_expiry_atm_from_instrument_master",
            "premium_ltp": None,
        }

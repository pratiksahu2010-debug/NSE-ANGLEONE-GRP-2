"""Provider-neutral market tick normalization.

The live connection is implemented by AngelOneAdapter. This module intentionally
contains no hard-coded unauthenticated WebSocket URL or parallel signal path.
"""
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import Optional

from config import settings


class WebSocketMessage:
    """Normalized market tick consumed by the candle builder."""

    def __init__(self, data: dict):
        self.raw = data if isinstance(data, dict) else {}
        self.type = self.raw.get("type", "tick")
        self.timestamp = self._parse_timestamp(self.raw.get("timestamp"))
        self.symbol = self._parse_symbol(self.raw)
        self.exchange = self._parse_exchange(self.raw)
        self.price = self._parse_price(self.raw)
        self.quantity = self._parse_quantity(self.raw)
        self.order_id = self._parse_id(("order_id", "orderId", "order_number"))
        self.trade_id = self._parse_id(("trade_id", "tradeId", "trade_number"))

    def _parse_timestamp(self, value) -> datetime:
        tz = ZoneInfo(settings.timezone)
        if isinstance(value, datetime):
            return value.astimezone(tz) if value.tzinfo else value.replace(tzinfo=tz)
        if isinstance(value, (int, float)):
            epoch = float(value)
            if epoch > 1e12:  # milliseconds
                epoch /= 1000.0
            return datetime.fromtimestamp(epoch, tz=tz)
        if value:
            try:
                parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
                return parsed.astimezone(tz) if parsed.tzinfo else parsed.replace(tzinfo=tz)
            except (ValueError, TypeError, OverflowError):
                pass
        return datetime.now(tz)

    @staticmethod
    def _parse_symbol(data: dict) -> str:
        for field in ("symbol", "tradingsymbol", "instrument", "name"):
            value = data.get(field)
            if value:
                return str(value).strip().upper()
        return ""

    @staticmethod
    def _parse_exchange(data: dict) -> str:
        for field in ("exchange", "segment", "exchange_segment"):
            value = data.get(field)
            if value:
                normalized = str(value).strip().upper()
                if normalized in ("NSE", "NSE_CM", "NFO", "NSE_FO", "BSE", "BFO", "MCX"):
                    return "NSE" if normalized == "NSE_CM" else ("NFO" if normalized == "NSE_FO" else normalized)
        return "NSE"

    @staticmethod
    def _parse_price(data: dict) -> float:
        for field in ("price", "last_traded_price", "last_price", "traded_price", "ltp"):
            value = data.get(field)
            if value is not None:
                try:
                    price = float(value)
                    if price > 0 and price == price and abs(price) != float("inf"):
                        return price
                except (ValueError, TypeError, OverflowError):
                    continue
        return 0.0

    @staticmethod
    def _parse_quantity(data: dict) -> int:
        for field in ("quantity", "last_traded_quantity", "traded_qty", "qty", "volume"):
            value = data.get(field)
            if value is not None:
                try:
                    return max(0, int(float(value)))
                except (ValueError, TypeError, OverflowError):
                    continue
        return 0

    def _parse_id(self, fields) -> Optional[str]:
        for field in fields:
            value = self.raw.get(field)
            if value:
                return str(value)
        return None

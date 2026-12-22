# Changes in 3.0.0

## Engines
- Removed Momentum Explosion. Added 2A Squeeze Expansion and 2B Relative Strength (`strategies/group2.py`).

## WebSocket (compared against angel-one/smartapi-python)
- SDK keeps subscriptions in a class-level dict that grew on every reconnect; now per connection.
- Ping every 10 s (SDK value; was 30 s). `WS_HEARTBEAT_SECONDS` overrides.
- Reconnect when data stops while pongs continue; daily re-login; re-login when history calls report an expired token.
- A malformed packet no longer closes the socket. NSE/NFO token collisions are routed by segment.
- History is reset only if the dropped connection had actually opened.

## Bugs fixed
- Stock option strikes below Rs 1,000 were read 100x too high, so the wrong contract was suggested.
- Database writes ran inside the tick path and could stall it at each candle boundary.
- Candles closed only on the next tick, so the 15:25 bar was never emitted.
- Pre-open/post-close ticks entered candles and VWAP.
- Late packets could double-count volume.
- Open outcomes carried into the next day; old queued Telegram alerts could be sent late.

## Unchanged
Database schema and Render plan. No order placement.

## Not verified
No live Angel One, Neon, Telegram or Render run. `repository.py` SQL was not executed. Engines are not backtested.

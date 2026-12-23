# NSE-MEX — NSE F&O Signal Bot (Group 2)

Signal-only service on completed 5-minute candles using Angel One SmartAPI. It never places orders.

## Engines
- **2A Volatility Squeeze Expansion:** bandwidth-percentile or Keltner compression, then a close outside the range with range expansion, time-of-day RVOL, DI and EMA9/21 agreement.
- **2B Relative Strength:** top/bottom-ranked stock leading its sector index (or NIFTY), aligned with VWAP and EMA9/21, breaking its own local structure after a higher low / lower high. Indices are excluded.

Scores run 0-100 (B 65+, A 80+, A+ 90+). Targets are 1R/2R/3R on the underlying. Signals run 09:30-14:45 IST. If both engines qualify in the same direction, the higher score wins (2A wins ties); opposite-direction simultaneous candidates are suppressed. All thresholds are untested starting values; backtest and paper trade first.

Trade management evaluates confirmed 5-minute CHoCH against the latest confirmed protected swing with a 0.1 ATR buffer. A 30-minute progress review exits only when MFE is below 0.5R and the current trade is not profitable; otherwise the trade can continue until a confirmed CHoCH, stop/target, session end, or 60-minute maximum. These are signal-management updates only, never automated orders. When the entry outbox row is still queued or has already been sent, the exit update is appended and queued for Telegram delivery. Outcome R is measured against the next completed candle open with the originally alerted structural stop/target levels; target distances may therefore differ from exact 1R/2R after an entry gap.

## Market data
- Angel One WebSocket 2.0, QUOTE mode, verified TLS, one socket, text ping every 10 s.
- Reconnects on missed pong or silent data, with backoff; daily re-login from 08:45 IST.
- Stock universe capped by `MAX_ACTIVE_SYMBOLS` (75), plus up to 8 sector indices for comparison.
- Candles close by the clock, so the last bar of the day is not lost.
- History: 20 calendar days, one request per `ANGELONE_HISTORY_REQUEST_INTERVAL_SECONDS` (default 30). A cold start with no cache takes about 40 minutes to seed all symbols.

## Render + Neon + Telegram

1. Create a Neon PostgreSQL database and set `DATABASE_URL` to its psycopg-compatible connection string (SSL required).
2. Set `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` on Render.
3. Add the Angel One environment variables listed above in Render’s Environment page.
4. Configure the existing Render service directly. Do not sync the checked-in `render.yaml` until its service name, region, plan, and settings have been reconciled with the live service.
5. Render start command: `uvicorn main:app --host 0.0.0.0 --port $PORT`.
6. `GET /ping` is a silent HTTP 204 keepalive endpoint; `GET /health` is public process liveness only; `GET /ready` is protected operational readiness that checks database, feed ownership, live-feed health, and complete validated history. `GET /ready`, `/signals`, and `/stats` require the `X-Internal-API-Token` header matching the secret `INTERNAL_API_TOKEN` environment variable.
7. `GET /signals?limit=50&symbol=RELIANCE` returns recent signal records; `GET /stats` returns signal counts, win rate, net R, average R, profit factor, and average MFE/MAE. These are gross underlying-price metrics; costs and slippage are not included.

The database saves each signal, its pending outcome record, and its Telegram outbox message in the same transaction. A background dispatcher retries delivery and moves alerts to a dead-letter state after five failed attempts. Outcomes are measured on the underlying: entry uses the next completed candle open, SL wins same-candle ambiguity, and TP1/TP2 outcomes are observational only. Signals still open at the end of the session are marked EXPIRED, and alerts undelivered after 15 minutes are dropped. Database connection pools are constrained for Render Free.

## Local setup

```bash
python -m venv .venv
# Activate the virtual environment for your OS
pip install -r requirements.txt
cp .env.example .env
python main.py
```

Run unit tests:

```bash
pip install -r requirements-dev.txt
pytest -q
```

GitHub Actions runs these tests on pushes and pull requests to `main`.

## Constraints
- Sector mapping is hand-maintained in `strategies/universe.py`.
- Exchange holidays are not built in.
- Option hints do not verify spread or liquidity.
- Render Free can spin down and is not a reliable always-on host.

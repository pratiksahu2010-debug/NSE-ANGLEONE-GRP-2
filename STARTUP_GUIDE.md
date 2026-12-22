# NSE-MEX Deployment & Startup Guide

## Required Render environment variables

Set the following under Render → service → Environment. Keep credentials as secret values; do not store them in the repository.

```env
DATABASE_URL=<Neon PostgreSQL connection string>
TELEGRAM_BOT_TOKEN=<Telegram bot token>
TELEGRAM_CHAT_ID=<Telegram destination chat id>
MARKET_DATA_PROVIDER=https://apiconnect.angelone.in
MARKET_DATA_API_KEY=<Angel One SmartAPI key>
ANGELONE_CLIENT_CODE=<Angel One client code>
ANGELONE_PIN=<Angel One PIN>
ANGELONE_TOTP_SECRET=<TOTP seed>
SIGNAL_MODE=SIGNAL_ONLY
ORDERS_ENABLED=false
TIMEZONE=Asia/Kolkata
LOG_LEVEL=INFO
```

The adapter uses Angel One SmartAPI session authentication (client code + PIN + TOTP seed), then obtains the JWT and feed token for WebSocket V2. The API key alone is not enough. The adapter resolves underlying NSE symbols to tokens using the authenticated API.

## Deploy

- Repository: `pratiksahu2010-debug/NSE-MEX`
- Branch: `main`
- Build command: `pip install -r requirements.txt`
- Start command: `uvicorn main:app --host 0.0.0.0 --port $PORT`
- Runtime: Python 3.11.8
- Render liveness path: `/ping`

## Endpoints

- `GET /ping`: returns an empty 204 without touching Neon, generating signals, or sending Telegram messages.
- `GET /health`: reports database, strategy, and WebSocket readiness. It is degraded while the feed or database is unavailable.

## Startup behavior and warm-up

Application startup does not block on Neon or market-data connection. Database initialization and feed connection run as background tasks with bounded retry. This keeps Render liveness responsive when a dependency is down.

Each symbol needs at least 140 completed bars across 4 or more sessions before it can signal. Relative volume compares the same clock slot over earlier sessions.

## Telegram reliability

Signal row and formatted Telegram message are written together to Neon. The outbox worker sends queued alerts, marks successful delivery, retries transient failures, and dead-letters after five unsuccessful attempts. Database persistence is required before an alert is queued.

## Signal-only safety

This service is intentionally restricted to `SIGNAL_MODE=SIGNAL_ONLY` and `ORDERS_ENABLED=false`. It does not contain a live order execution path. Price levels refer to the underlying; the option contract shown is an unverified hint.

## Tests

```bash
pip install -r requirements.txt -r requirements-dev.txt
pytest -q
```

GitHub Actions also runs the unit tests on pushes and pull requests to `main`.

## Troubleshooting

- **Feed disabled:** Render must contain `ANGELONE_CLIENT_CODE`, `ANGELONE_PIN`, and `ANGELONE_TOTP_SECRET` alongside `MARKET_DATA_API_KEY`. Confirm the SmartAPI account has market-data access.
- **No signals after startup:** expected during warm-up; also check `/health`, session times, symbol resolution, score and RVOL thresholds, and logs.
- **Neon unavailable:** `/ping` remains responsive, but signals are not delivered because durable signal/outbox persistence is required.
- **Telegram delivery fails:** check token/chat ID and the outbox retry/dead-letter logs.
- **Invalid environment:** use the documented names exactly; this service refuses live-order mode.

Trading F&O involves significant risk. This bot is for research/educational use and requires independent validation.

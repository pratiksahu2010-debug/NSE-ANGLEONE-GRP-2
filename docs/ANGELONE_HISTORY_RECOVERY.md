# Angel One historical candle recovery

NSE-MEX remains an Angel One-only market-data bot. It uses Angel One historical REST candles for warm-up and the existing SmartAPI WebSocket for live market data.

## Official SmartAPI constraints

References (official Angel One documentation):

- Market data and Historical API: https://smartapi.angelone.in/docs/MarketData
- Rate limits: https://smartapi.angelone.in/docs/RateLimit

The published Historical `getCandleData` limits are 2 requests/second, 40 requests/minute, and 2,000 requests/hour per client code. The MarketData documentation states that a five-minute request can cover up to 100 days. A 403 response containing `Access denied because of exceeding rate limit` is a rate-limit denial; the application must not retry aggressively or attempt to evade it.

Angel One's SmartAPI forum has specifically recommended fetching historical candles before market hours and using WebSocket streaming during market hours:
https://smartapi.angelone.in/smartapi/forum/recent

## Recovery behavior

1. The first successful premarket REST warm-up validates completed candles for every configured underlying.
2. Validated historical candles are upserted into the additive `market_candle` table.
3. Each completed live candle is also persisted to Neon.
4. On a later process start, the bot restores up to the previous 10 calendar days from Neon and checks the existing minimum indicator warm-up requirement before marking each symbol seeded.
5. If the cache is missing or insufficient, the existing premarket-only Angel One REST warm-up remains responsible for obtaining the missing history.
6. Signal generation remains blocked until all subscribed symbols pass the existing history gate.

The cache is not a substitute for an initial successful Angel One history seed. If Angel One rejects the first seed with 403 and Neon has no valid cache yet, code cannot safely manufacture the missing candles. Keep signals blocked and contact SmartAPI support if the documented rate limit continues to reject requests at conservative pacing.

## Scope guarantees

- No alternate market-data provider is introduced.
- No request-rate increase or rate-limit bypass is introduced.
- No strategy, indicator, entry, exit, or risk thresholds are changed.
- No signal or outcome history is deleted or modified.
- The new table is additive and is created by the application's existing SQLAlchemy `create_all` startup step.
- The bot remains `SIGNAL_ONLY`; it never places orders.

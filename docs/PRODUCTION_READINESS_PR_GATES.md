# Production readiness PR: implementation and release gates

This pull request applies safe, reviewable code changes without changing strategy thresholds, symbol selection, candle freshness rules, or order-execution behavior.

## Included changes

- Scope the global log-record redaction factory to Angel One SDK logger namespaces. Uvicorn and application log records retain their original formatting arguments.
- Add regression tests for Uvicorn access-log formatting and Angel One SDK credential redaction.
- Use a 20-minute CI job ceiling, a 90-second per-test timeout, and emit the 25 slowest test durations and emit the 25 slowest test durations.
- Make /ready fail closed until validated history warm-up is complete for the resolved universe, rather than treating one seeded symbol as sufficient.
- Correct README endpoint access and liveness/readiness documentation.
- Preserve /ping as a silent HTTP 204 keepalive and /health as public process liveness.

## P0 — security: manual release gates

- [ ] Rotate the Angel One API key and invalidate prior sessions because historical logs exposed credential material. This cannot be done by a code change.
- [ ] Confirm whether a linked Render environment group provides INTERNAL_API_TOKEN; if not, add a strong secret in the existing Render service. Do not commit or share the token.
- [ ] Verify unauthenticated /ready, /signals, and /stats fail closed, and authenticated access works.
- [ ] Review access to retained historical logs.

## P1 — memory and backpressure: remaining validation

- [ ] Profile peak RSS during instrument-master download/JSON parsing, symbol resolution, filtering, history restore, warm-up, and market-open tick load.
- [ ] If peak RSS remains high, replace full-response materialization with bounded/streaming ingestion; the existing change reduces retained rows but does not bound peak parsing memory.
- [ ] Run realistic 75-symbol tick-burst, queue saturation, reconnect, and resynchronization tests. Preserve strict candle freshness and the configured universe.
- [ ] Require memory below the agreed ceiling with no OOM/restarts over three complete market sessions.

## P2 — data correctness

- [x] /health remains liveness-only; /ready is operational readiness.
- [x] Readiness now requires complete validated history and no unresolved symbols in the resolved universe.
- [ ] Add/verify an exchange holiday calendar before treating weekday clock time as proof that the NSE session is open.
- [ ] Verify subscription acknowledgements, all configured symbol mappings, heartbeat, reconnect/resubscribe, and completed-candle-only processing in a live session.

## P3 — CI

- [x] [x] Bound CI runtime with a 20-minute job ceiling and 90-second per-test timeout.
- [x] Add pytest --durations=25 to identify slow tests.
- [ ] Require the PR workflow to pass on this exact head SHA. A running, cancelled, or skipped workflow is not a pass.
- [ ] Use the timing report to replace unnecessary real-time sleeps with deterministic event/fake-clock tests without weakening behavior.

## P4 — database and Telegram

- [x] Existing code commits signal, outcome, and Telegram outbox records atomically.
- [x] Existing dispatcher retries and dead-letters after five failures; alerts older than 15 minutes expire.
- [ ] Test delivery against a controlled test destination, including Telegram 429/network failures, process restart during send, and database failure after Telegram accepts a message.
- [ ] Document at-least-once delivery semantics and verify outbox reconciliation. Never send a fabricated trading signal to the production channel.

## P5 — release soak

- [ ] Run three consecutive full NSE market sessions after P0–P4.
- [ ] Capture peak memory, restarts, tick/pong freshness, queue high-water/drops, history coverage, DB errors, and Telegram sent/retry/dead-letter counts.
- [ ] Reconcile every real signal with its database row and outbox delivery state.
- [ ] Only then mark production signal delivery ready. This is not a claim of strategy profitability.

## Explicit safety boundaries

- SIGNAL_MODE=SIGNAL_ONLY and ORDERS_ENABLED=false remain mandatory.
- No strategy thresholds, engines, symbol universe, session times, or strict candle-freshness rules are changed.
- Do not sync the current root render.yaml against production until its service identity and region mismatch are reconciled. The live service is in Singapore; the checked-in Blueprint currently declares another service name and Oregon.
- No Render environment changes, broker credential rotation, live Telegram test, or production deployment is performed by this PR.

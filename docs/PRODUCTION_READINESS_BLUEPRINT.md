# Production Readiness Blueprint — NSE-ANGLEONE-GRP-2

**Audit snapshot:** 2026-12-23 (Render workspace/service checked directly)  
**Scope:** signal-only NSE F&O alerts bot; Angel One market data; Neon PostgreSQL; Telegram; Render web service.  
**Current production posture:** NOT PRODUCTION-READY. The service is deployed and available, but stability, CI, operational readiness and security gates remain open.

## 1. Current verified state

| Area | Verified observation | Status |
|---|---|---|
| Render service | `NSE-ANGLEONE-GRP-2`, Singapore, Free plan, one instance, main branch, auto-deploy on commit | Running |
| Current code | Memory-retention change `e4ebf30444a2746325db47292b67a046df1d4849` deployed live | Deployed; needs soak validation |
| Render health path | Actual service setting is `/health` | Correct |
| `/ping` | Returns HTTP 204 with no body and no side effects | Preserve as keepalive |
| `/health` | Public, read-only process liveness; does not test Neon or Angel One | Correct liveness design |
| `/ready` | Protected by `INTERNAL_API_TOKEN`; checks DB, feed lease, WebSocket freshness and history | Cannot be verified from current env listing |
| Private diagnostics | `/ready`, `/signals`, `/stats` require `INTERNAL_API_TOKEN` | Env key was not present in the service's listed keys |
| Memory | Previous 512 MiB OOM kill confirmed. Old instance was around 444 MB; new instance showed about 321 MB shortly after deployment | Improved early reading; not yet a full market-session soak |
| GitHub CI | Previous run was cancelled at the unit-test step after the 10-minute job timeout. New run #12 had reached unit tests and was still in progress at audit time | Not yet passed |
| Keepalive | GitHub Actions calls `/ping` on weekdays during NSE hours, UTC cron schedule | Configured; request-success history not independently proven in this audit |
| Trading safety | Config validation rejects non-`SIGNAL_ONLY` mode and `ORDERS_ENABLED=true` | Keep locked |
| Telegram | Durable DB outbox exists with retries and dead-letter after five attempts | Needs end-to-end delivery verification |

### Important deployment/configuration discrepancy

The checked-in `render.yaml` does **not** describe the actual service consistently: it declares a different service name and the Oregon region, while the live service is `NSE-ANGLEONE-GRP-2` in Singapore. Do not apply/sync this Blueprint against the live service until its identity, region, plan and environment are reconciled. An indiscriminate Blueprint sync could unintentionally alter or recreate infrastructure.

## 2. Immediate blockers (P0)

### P0.1 Restore protected operational visibility
- Add a strong random `INTERNAL_API_TOKEN` as a secret environment variable in the existing Render service.
- Do not place the token in Git, `render.yaml`, logs, chat, or a public health response.
- Verify unauthenticated calls to `/ready`, `/signals`, and `/stats` fail closed; verify authenticated calls succeed.
- Use the token only from a trusted operator client. Never make diagnostics public to avoid this configuration step.
- Current environment-key listing did not include `INTERNAL_API_TOKEN`; confirm whether a linked environment group supplies it before treating this as resolved.

### P0.2 Rotate exposed broker credentials
- Historical logs were previously found to contain sensitive Angel One authentication material.
- Rotate the Angel One API key and invalidate old sessions/tokens. Review access to retained logs.
- Never paste credentials into an issue, commit, chat, or diagnostic output.
- Keep the current log-redaction regression tests and add tests for exception strings, request headers, websocket close/error payloads and nested SDK log records.

### P0.3 Prove the current deploy is stable
- The instrument-master retention fix is live. It resolves underlying tokens first, then retains only NFO OPTIDX/OPTSTK rows for configured underlyings.
- This reduces retained memory, but `response.json()` still materializes the full instrument master and token resolution temporarily creates intermediate collections. Therefore it does not yet prove peak memory is safe.
- Observe memory during cold start, instrument-master parsing, history restore, REST warm-up, market-open tick load and a full market session.
- Do not call the memory issue fixed until peak RSS remains below 80% of the 512 MiB limit (under 410 MiB) with no OOM/restarts across at least three consecutive market sessions. Prefer a lower steady-state target below 350 MiB.

## 3. Engineering remediation plan

### P1 — Memory and backpressure

1. Add memory instrumentation at process start, before/after instrument-master download/resolve/filter, after history restore, after warm-up and periodically during market hours. Report RSS/peak RSS only; never report secrets.
2. Make instrument-master ingestion memory-bounded. Prefer streaming JSON parsing or a temporary-file strategy; build only the token map and configured-underlying option rows. Avoid holding full raw rows plus large intermediate lists/sets longer than required.
3. Audit all long-lived structures:
   - Candle history is a deque capped at 1,000 bars per symbol.
   - Tick queue is bounded at 5,000 items and uses a semaphore for callbacks awaiting loop handoff.
   - Verify overflow/resync never silently loses a candle boundary or evaluates a partial candle.
   - Ensure option-token subscriptions are bounded and evicted when no longer needed.
   - Ensure pending closed-candle buckets and diagnostic collections cannot grow without limit.
4. Add load tests with 75 configured symbols, all context indices, realistic tick bursts, reconnect/resync and warm-up. Assert queue high-water mark, dropped tick count, processing delay and memory ceilings.
5. Do not reduce the configured universe or weaken candle freshness checks as a memory workaround. Do not change strategy thresholds as part of infrastructure remediation.

### P2 — Startup, feed and data correctness

1. Preserve non-blocking ASGI startup: `/health` must answer while dependencies retry in the background.
2. Keep `/health` as process liveness only; keep `/ready` as authenticated operational readiness.
3. Readiness must fail when the DB is unavailable, feed lease is not owned, WebSocket is stale/unsubscribed, tick worker is dead, or no valid history exists for signal evaluation.
4. During non-market hours/weekends, readiness must report that live ticks are not expected rather than treating a quiet feed as a failure. Add exchange-holiday handling before using the endpoint as a market-session alert.
5. Verify exact subscription count and acknowledgements, token-to-symbol mapping, heartbeat/pong age, reconnect/resubscribe, and no duplicate feed owner.
6. Validate candle timestamps, timezone, completed-bar-only evaluation, gap handling, duplicate suppression, volume/VWAP reset and restart recovery.
7. Verify 20-day history restore and minimum contiguous bars per symbol. Report partial symbols explicitly; never mark a symbol ready on empty, stale, duplicate-only or incomplete history.
8. Keep signal persistence atomic with outbox insertion. Verify signal deduplication and outcome evaluation are idempotent across restarts.

### P3 — CI and test reliability

1. The workflow currently has a 10-minute job timeout; the last observed run was cancelled while `pytest -q` was executing. Increase the test job timeout to 25–30 minutes after identifying the slow tests.
2. Split tests into fast deterministic unit tests and slower integration/reliability tests. Keep both required before production deploy.
3. Add per-test duration reporting (`pytest --durations=25`) and identify tests that wait on real-time sleeps; replace sleeps with events/fake clocks where possible without weakening the behavior being tested.
4. Add explicit regression tests for:
   - instrument-master filtering preserving every configured underlying and option expiry/strike needed by the selector;
   - memory-bounded ingestion and no full-master retention after login;
   - `/ping` returns 204 with empty body and has no DB, feed, scheduler or Telegram side effects;
   - `/health` is public and independent of DB/feed;
   - `/ready` and diagnostics fail closed without the internal token;
   - shutdown drains/cancels workers and releases feed lease only after socket termination;
   - outbox retries, dead-letter, expiry and duplicate-delivery behavior.
5. Require green CI on the exact commit intended for production. A cancelled or skipped run is not a pass.

### P4 — Telegram, database and operational recovery

1. Run a controlled end-to-end test using a clearly labelled test destination/message; verify signal row + outbox row commit atomically, dispatcher sends once, and sent status is persisted.
2. Test transient Telegram 429/network errors, worker restart during send, DB outage/recovery, dead-letter and expired alerts. Never create a fake trading signal in the production channel.
3. Verify Neon SSL, connection pool limits, reconnect behavior, schema/indexes and backup/restore procedure. Test DB failover with the feed lease.
4. Confirm lease renewal, lease-loss shutdown and safe takeover after a process crash. A second instance must never own a parallel Angel One socket.
5. Add alerting for OOM/restart, feed stale, subscription mismatch, history incomplete, DB down, outbox backlog/dead-letter growth, and repeated signal-processing exceptions.
6. Document operator actions for: expired Angel One session, TOTP/login failure, WebSocket reconnect loop, Neon outage, Telegram failure, and rollback to last known-good deploy.

### P5 — Market-session soak and controlled release

- Run at least three consecutive full NSE sessions in signal-only mode after P0–P4.
- Keep `ORDERS_ENABLED=false`; no order-placement path is to be enabled.
- Verify 75-symbol universe remains unchanged and all configured symbols resolve as expected.
- Capture a daily report: uptime/restarts, memory peak, CPU, feed tick age, pong age, queue delay/high-water, dropped ticks, history coverage, candle freshness, signal counts/rejection reasons, DB errors, Telegram sent/retry/dead-letter counts.
- Reconcile every generated signal against persisted DB row and Telegram outbox status.
- Only then label the service production-ready for **signal delivery**. This does not establish trading profitability; strategy validation and paper trading remain separate.

## 4. Render and repository configuration blueprint

### Live Render settings to preserve
- Service: `NSE-ANGLEONE-GRP-2`
- Region: Singapore
- Current plan: Free (512 MiB memory ceiling observed)
- Branch: `main`, auto-deploy on commit
- Health Check Path: `/health`
- Start command: `uvicorn main:app --host 0.0.0.0 --port $PORT`
- One process/instance for the in-process scheduler and feed owner until a separate worker architecture is deliberately designed.

### Endpoint contract
| Endpoint | Access | Contract |
|---|---|---|
| `GET /ping` | Public | HTTP 204, empty body, no side effects; keepalive only |
| `GET /health` | Public | Liveness only; 200 after app initialization, 503 while starting |
| `GET /ready` | Internal token | Operational readiness and feed/history diagnostics |
| `GET /signals` | Internal token | Recent persisted signal audit |
| `GET /stats` | Internal token | Outcome/analytics summary |

### Environment-key audit
Render's service key listing showed the following names. Verify values in the dashboard only; never disclose them in logs or chat.

- Broker: `MARKET_DATA_API_KEY`, `ANGELONE_CLIENT_CODE`, `ANGELONE_PIN`, `ANGELONE_TOTP_SECRET`
- Market data: `MARKET_DATA_PROVIDER`, `WS_HEARTBEAT_SECONDS`
- Database: `DATABASE_URL`, `SQLALCHEMY_POOL_SIZE`, `SQLALCHEMY_MAX_OVERFLOW`
- Telegram: `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`
- Safety/strategy: `SIGNAL_MODE`, `ORDERS_ENABLED`, `MIN_SIGNAL_SCORE`, `SQUEEZE_PERCENTILE`, `SQUEEZE_RVOL_MIN`, `RS_RANK_PERCENTILE`, `RS_RVOL_MIN`, `SIGNAL_COOLDOWN_CANDLES`
- Operations: `TIMEZONE`, `LOG_LEVEL`

**Missing from this key listing:** `INTERNAL_API_TOKEN`. Confirm whether a linked environment group supplies it; otherwise add it as a secret.

### Blueprint reconciliation warning
Before changing `render.yaml`, align its service name, region, plan and settings with the existing live service. The checked-in file currently says `nse-fno-momentum-bot` and `oregon`; live Render says `NSE-ANGLEONE-GRP-2` and `singapore`. Do not run Blueprint sync/approval until a plan preview shows only intended changes. Do not create a second production service accidentally.

## 5. Release gates (all required)

- [ ] Angel One credentials rotated; old sessions invalidated; historical logs access reviewed.
- [ ] `INTERNAL_API_TOKEN` confirmed or added; protected endpoints verified.
- [ ] Render `/health` path remains configured; `/ping` tested as silent 204.
- [ ] Instrument master memory patch tested on realistic master data; peak RSS below agreed ceiling.
- [ ] No OOM/restarts for three consecutive market sessions.
- [ ] Full CI suite passes on the release SHA (not cancelled).
- [ ] Feed subscription, heartbeat, reconnect and lease ownership verified.
- [ ] Candle freshness/history coverage verified for the unchanged configured universe.
- [ ] DB persistence/outbox/Telegram delivery and recovery verified end-to-end.
- [ ] No stale/duplicate/partial-candle signals across restart and feed-gap tests.
- [ ] Strategy remains signal-only; `ORDERS_ENABLED=false`.
- [ ] Operator runbook, rollback and alerting tested.

## 6. Explicit non-goals

This blueprint does not change signal logic, engine thresholds, symbol universe, scoring, session times, or trading risk rules. It does not enable order execution. It does not claim profitable performance. Infrastructure readiness and strategy profitability must be assessed independently.

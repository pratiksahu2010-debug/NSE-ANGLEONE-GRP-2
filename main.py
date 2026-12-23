"""NSE F&O signal service: squeeze expansion and relative strength (signal-only)."""
import asyncio
import hmac
import logging
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, time as dt_time, timezone
from zoneinfo import ZoneInfo
from typing import Any, Dict

import structlog
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from config import settings
from database.repository import init_database, get_session, save_signal_to_db
from market_data.websocket_client import WebSocketMessage
from strategies.group2 import BAR, Group2Strategy, Signal
from strategies.universe import CONTEXT_INDICES

structlog.configure(processors=[structlog.processors.JSONRenderer()])

def _nse_regular_session_expected(now=None) -> bool:
    """Clock-based NSE cash/F&O session window (weekdays; exchange holidays not embedded)."""
    local_now = now or datetime.now(ZoneInfo(settings.timezone))
    local_time = local_now.timetz().replace(tzinfo=None)
    return local_now.weekday() < 5 and dt_time(9, 15) <= local_time < dt_time(15, 30)

logger = structlog.get_logger(__name__)


def _authorize_private_endpoint(request: Request):
    """Require a separately configured secret for diagnostic and signal APIs."""
    expected = os.getenv("INTERNAL_API_TOKEN", "").strip()
    supplied = request.headers.get("X-Internal-API-Token", "")
    if not expected:
        return JSONResponse({"error": "private_api_not_configured"}, status_code=503)
    if not supplied or not hmac.compare_digest(supplied, expected):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    return None

app_state: Dict[str, Any] = {
    "websocket_client": None,
    "strategy": None,
    "is_running": False,
    "ws_task": None,
    "shutdown_event": None,
    "database_status": "not_initialized",
    "outbox_task": None,
    "last_tick_at": None,
    "last_candle_at": None,
    "candle_task": None,
    "closed_candles": {},
    "feed_lock_connection": None,
    "feed_lock_owned": False,
}

# A short database lease ensures one Angel One feed owner across overlapping
# Render instances. A table lease works with Neon pooled (transaction-mode) URLs,
# unlike session-level PostgreSQL advisory locks.
FEED_LEASE_NAME = "nse-mex-angelone-feed"
FEED_LEASE_OWNER_ID = f"{os.getenv('RENDER_INSTANCE_ID', 'local')}:{uuid.uuid4().hex}"


async def _database_bootstrap():
    """Initialize Neon and monitor connectivity so transient outages recover."""
    if not settings.database_url:
        app_state["database_status"] = "not_configured"
        logger.error("DATABASE_URL is missing; signals cannot be persisted or delivered")
        return
    delay = 2.0
    initialized = False
    while not app_state["shutdown_event"].is_set():
        session = None
        try:
            if not initialized:
                await init_database()
                initialized = True
            else:
                from sqlalchemy import text
                session = await get_session()
                await session.execute(text("SELECT 1"))
            app_state["database_status"] = "healthy"
            delay = 5.0
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            app_state["database_status"] = "degraded"
            logger.error("Neon database check failed; retrying",error=str(exc),retry_seconds=delay)
            initialized = False
            try:
                await asyncio.wait_for(app_state["shutdown_event"].wait(),timeout=delay)
                return
            except asyncio.TimeoutError:
                delay = min(delay*2.0,30.0)
        finally:
            if session is not None: await session.close()
        try:
            await asyncio.wait_for(app_state["shutdown_event"].wait(),timeout=30.0)
            return
        except asyncio.TimeoutError:
            continue

async def _acquire_feed_lock():
    """Acquire an atomic Neon lease before creating an Angel One session."""
    from sqlalchemy import text
    from database.repository import get_db_engine

    connection = await get_db_engine().connect()
    try:
        await connection.execute(text("""
            CREATE TABLE IF NOT EXISTS bot_feed_leases (
                lease_name TEXT PRIMARY KEY,
                owner_id TEXT NOT NULL,
                lease_until TIMESTAMPTZ NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """))
        result = await connection.execute(text("""
            INSERT INTO bot_feed_leases (lease_name, owner_id, lease_until, updated_at)
            VALUES (:lease_name, :owner_id, NOW() + INTERVAL '60 seconds', NOW())
            ON CONFLICT (lease_name) DO UPDATE
            SET owner_id = EXCLUDED.owner_id,
                lease_until = EXCLUDED.lease_until,
                updated_at = NOW()
            WHERE bot_feed_leases.lease_until < NOW()
               OR bot_feed_leases.owner_id = EXCLUDED.owner_id
            RETURNING owner_id
        """), {"lease_name": FEED_LEASE_NAME, "owner_id": FEED_LEASE_OWNER_ID})
        owner = result.scalar()
        await connection.commit()
        if owner != FEED_LEASE_OWNER_ID:
            await connection.close()
            return False
        app_state["feed_lock_connection"] = connection
        app_state["feed_lock_owned"] = True
        logger.info("Exclusive Angel One feed lease acquired")
        return True
    except BaseException:
        await connection.close()
        raise


async def _release_feed_lock():
    """Release only this process's lease; never delete a successor's lease."""
    from sqlalchemy import text

    connection = app_state.get("feed_lock_connection")
    app_state["feed_lock_connection"] = None
    app_state["feed_lock_owned"] = False
    if connection is None:
        return
    try:
        await connection.execute(text("""
            DELETE FROM bot_feed_leases
            WHERE lease_name = :lease_name AND owner_id = :owner_id
        """), {"lease_name": FEED_LEASE_NAME, "owner_id": FEED_LEASE_OWNER_ID})
        await connection.commit()
    except Exception as exc:
        logger.warning("Feed lease release failed; it will expire automatically",
                       error_type=type(exc).__name__)
    finally:
        await connection.close()


async def _feed_lock_guard():
    """Renew the Neon feed lease; fail closed if ownership is lost."""
    from sqlalchemy import text

    connection = app_state.get("feed_lock_connection")
    if connection is None:
        return False
    while not app_state["shutdown_event"].is_set():
        try:
            await asyncio.wait_for(app_state["shutdown_event"].wait(), timeout=15.0)
            return True
        except asyncio.TimeoutError:
            pass
        try:
            result = await connection.execute(text("""
                UPDATE bot_feed_leases
                SET lease_until = NOW() + INTERVAL '60 seconds', updated_at = NOW()
                WHERE lease_name = :lease_name
                  AND owner_id = :owner_id
                  AND lease_until > NOW()
                RETURNING owner_id
            """), {"lease_name": FEED_LEASE_NAME, "owner_id": FEED_LEASE_OWNER_ID})
            still_owner = result.scalar() == FEED_LEASE_OWNER_ID
            await connection.commit()
            if still_owner:
                continue
            raise RuntimeError("feed lease expired or was taken by another instance")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            app_state["feed_lock_owned"] = False
            logger.error("Neon feed lease lost; stopping market data feed",
                         error_type=type(exc).__name__)
            client = app_state.get("websocket_client")
            if client is not None:
                client._stop_event.set()
                if client._async_stop_event is not None:
                    client._async_stop_event.set()
                wsapp = getattr(client, "_wsapp", None)
                if wsapp is not None:
                    try:
                        wsapp.close()
                    except Exception:
                        pass
            return False
    return True


async def _stop_websocket_client():
    """Fully stop the socket/thread before its exclusive Neon feed lease is released."""
    client = app_state.get("websocket_client")
    if client is None:
        return
    try:
        await client.stop()
    except Exception as exc:
        logger.warning("WebSocket stop failed before feed lease release",
                       error_type=type(exc).__name__)
    finally:
        app_state["websocket_client"] = None


async def _websocket_bootstrap():
    """Run one feed owner at a time; retry lock acquisition and startup safely."""
    delay = max(1.0, float(getattr(settings, "ws_reconnect_base_delay", 2.0)))
    attempt = 0
    while not app_state["shutdown_event"].is_set():
        if app_state.get("database_status") != "healthy":
            try:
                await asyncio.wait_for(app_state["shutdown_event"].wait(), timeout=3.0)
                return
            except asyncio.TimeoutError:
                continue

        guard_task = None
        try:
            acquired = await _acquire_feed_lock()
            if not acquired:
                logger.warning("Another Render instance owns the Angel One feed; this instance will remain standby")
                try:
                    await asyncio.wait_for(app_state["shutdown_event"].wait(), timeout=15.0)
                    return
                except asyncio.TimeoutError:
                    continue

            guard_task = asyncio.create_task(_feed_lock_guard(), name="angelone-feed-lock-guard")
            attempt += 1
            client = await start_websocket()
            if client is None:
                logger.warning("Market data feed remains disabled; configure an authenticated provider")
                return
            logger.info("WebSocket bootstrap succeeded", attempt=attempt)
            lock_retained = await guard_task
            if lock_retained:
                return  # graceful application shutdown
            await client.stop()
            app_state["websocket_client"] = None
            logger.warning("Feed owner stopped after Neon lock loss; retrying exclusive ownership")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("WebSocket bootstrap failed", attempt=attempt,
                         error_type=type(exc).__name__, error=str(exc))
            logger.warning("Retrying market data bootstrap with bounded backoff",
                           attempt=attempt, delay_seconds=delay)
            try:
                await asyncio.wait_for(app_state["shutdown_event"].wait(), timeout=delay)
                return
            except asyncio.TimeoutError:
                delay = min(delay * 2, 300.0)  # avoid login bans on a persistent failure
        finally:
            # Keep renewing the lease while the SDK thread/socket is shutting
            # down. A successor must not acquire the feed lease while this
            # process can still receive callbacks.
            await _stop_websocket_client()
            if guard_task is not None and not guard_task.done():
                guard_task.cancel()
                try:
                    await guard_task
                except asyncio.CancelledError:
                    pass
            await _release_feed_lock()


async def _telegram_outbox_dispatcher():
    """Deliver persisted Telegram messages and retry transient failures."""
    from database.repository import expire_stale_telegram_outbox, get_pending_telegram_outbox, mark_telegram_outbox_sent, mark_telegram_outbox_failed
    from notifications.telegram import send_telegram_signal

    while app_state.get("is_running") and not app_state["shutdown_event"].is_set():
        try:
            if app_state.get("database_status") == "healthy":
                await expire_stale_telegram_outbox(max_age_minutes=15)
                pending = await get_pending_telegram_outbox(limit=10)
                for item in pending:
                    if app_state["shutdown_event"].is_set():
                        return
                    delivered = await send_telegram_signal(item["message"])
                    if delivered:
                        await mark_telegram_outbox_sent(item["id"])
                        logger.info("Telegram outbox delivery succeeded", outbox_id=item["id"],
                                    signal_id=item["signal_id"])
                    else:
                        await mark_telegram_outbox_failed(item["id"], "Telegram send returned false")
                        logger.warning("Telegram outbox delivery failed; retry/dead-letter recorded",
                                       outbox_id=item["id"], attempt=item["attempts"] + 1)
                        await asyncio.sleep(2.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("Telegram outbox dispatcher error", error=str(exc))
        try:
            await asyncio.wait_for(app_state["shutdown_event"].wait(), timeout=5.0)
            return
        except asyncio.TimeoutError:
            continue


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting NSE F&O Signal Bot")
    app_state["shutdown_event"] = asyncio.Event()
    try:
        app_state["strategy"] = Group2Strategy()
        app_state["closed_candles"] = {}
        app_state["websocket_client"] = None
        app_state["last_tick_at"] = None
        app_state["last_candle_at"] = None
        app_state["database_status"] = "not_initialized"
        app_state["is_running"] = True
        # Liveness is independent of database/feed startup.
        app_state["db_task"] = asyncio.create_task(_database_bootstrap())
        app_state["ws_task"] = asyncio.create_task(_websocket_bootstrap())
        app_state["outbox_task"] = asyncio.create_task(_telegram_outbox_dispatcher())
        app_state["candle_task"] = asyncio.create_task(_candle_scheduler())
        logger.info("Application startup complete")
        yield
    except Exception as exc:
        logger.error("Startup/runtime error", error=str(exc))
        raise
    finally:
        await shutdown()


async def shutdown():
    logger.info("Shutting down bot")
    app_state["is_running"] = False
    event = app_state.get("shutdown_event")
    if event:
        event.set()
    for task_key in ("ws_task", "db_task", "outbox_task", "candle_task"):
        task = app_state.get(task_key)
        if task and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
    client = app_state.get("websocket_client")
    if client:
        try:
            await client.stop()
        except Exception as exc:
            logger.warning("WebSocket stop failed", error=str(exc))
    app_state["websocket_client"] = None
    try:
        from database.repository import close_database
        await close_database()
    except Exception as exc:
        logger.warning("Database pool disposal failed", error=str(exc))
    logger.info("Bot shutdown complete")


app = FastAPI(
    lifespan=lifespan,
    title="NSE F&O Signal Bot",
    description="Closed-candle Group 2 signal service; SIGNAL_ONLY, no order placement.",
    version="3.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
)


@app.get("/ping", include_in_schema=False)
async def ping():
    """Silent Render keepalive: return no response body or perform side effects."""
    return Response(status_code=204)


@app.get("/stats", include_in_schema=False)
async def signal_stats(request: Request):
    """Private signal counts and observed underlying-price outcome statistics."""
    denied = _authorize_private_endpoint(request)
    if denied is not None:
        return denied
    try:
        from database.repository import get_signal_analytics
        return await get_signal_analytics()
    except Exception as exc:
        logger.error("Signal analytics unavailable",error=str(exc))
        return JSONResponse({"error":"analytics_unavailable"},status_code=503)

@app.get("/signals", include_in_schema=False)
async def recent_signals(request: Request, limit: int = 50, symbol: str = None):
    """Private recent persisted signal audit records."""
    denied = _authorize_private_endpoint(request)
    if denied is not None:
        return denied
    try:
        from database.repository import get_signal_history
        return {"signals":await get_signal_history(symbol=symbol,limit=max(1,min(int(limit),200)))}
    except Exception as exc:
        logger.error("Signal history unavailable",error=str(exc))
        return JSONResponse({"error":"signal_history_unavailable"},status_code=503)
@app.get("/ready", include_in_schema=False)
async def readiness_check(request: Request):
    """Private operational readiness: database, authenticated feed, and recent market data."""
    denied = _authorize_private_endpoint(request)
    if denied is not None:
        return denied
    client = app_state.get("websocket_client")
    # Market data is expected only during the regular weekday session window.
    # This is a clock-based check, not an exchange-holiday calendar.
    market_session_expected = _nse_regular_session_expected()
    from market_data.feed_health import evaluate_feed_health
    feed = evaluate_feed_health(client, app_state.get("last_tick_at"), market_session_expected)
    tick_age, pong_age, queue_size = feed["tick_age"], feed["pong_age"], feed["queue_size"]
    market_data_fresh, heartbeat_ok, feed_ok = feed["market_data_fresh"], feed["heartbeat_ok"], feed["feed_ok"]
    db_ok = app_state.get("database_status") == "healthy"
    feed_lock_owned = bool(app_state.get("feed_lock_owned"))
    ready = bool(app_state.get("is_running") and app_state.get("strategy") and db_ok and feed_ok and feed_lock_owned)
    history_complete = bool(client and getattr(client, "history_warmup_complete", False))
    history_metrics = getattr(client, "history_metrics", {}) if client else {}
    seeded_names = sorted({str(item).upper() for item in getattr(client, "history_seeded_symbols", set())}) if client else []
    token_map = getattr(client, "_token_to_symbol", {}) if client else {}
    resolved_names = sorted({str(item).upper() for item in token_map.values()})
    # Fall back only for test doubles/older adapter implementations.
    if client and not resolved_names:
        resolved_names = sorted({str(item).upper() for item in getattr(client, "symbols", [])})
    unseeded_names = sorted(set(resolved_names) - set(seeded_names))
    # A single unavailable symbol must not stop already-seeded symbols.
    # Report partial history separately while keeping the engine available.
    history_ok = bool(seeded_names)
    history_partial = bool(unseeded_names)
    ready = bool(ready and history_ok)
    payload = {"ready":ready,"database":app_state.get("database_status"),
               "feed_lock_owned":feed_lock_owned,
               "websocket":"connected" if client and client.is_connected else "disconnected",
               "market_session_expected":market_session_expected,
               "market_data_fresh":market_data_fresh,
               "websocket_heartbeat_healthy":heartbeat_ok,
               "websocket_healthy":feed_ok,
               "websocket_unhealthy_reasons":feed["unhealthy_reasons"],
               "websocket_health":feed["snapshot"],
               "last_tick_age_seconds":round(tick_age,1) if tick_age is not None else None,
               "last_text_pong_age_seconds":round(pong_age,1) if pong_age is not None else None,
               "last_candle_at":app_state.get("last_candle_at").isoformat() if app_state.get("last_candle_at") else None,
               "queue_size":queue_size,
               "tick_queue_capacity":(feed["snapshot"] or {}).get("tick_queue_capacity"),
               "tick_queue_high_watermark":(feed["snapshot"] or {}).get("tick_queue_high_watermark"),
               "pending_tick_handoffs":(feed["snapshot"] or {}).get("pending_tick_handoffs"),
               "tick_queue_delay_seconds":feed.get("tick_queue_delay_seconds"),
               "tick_queue_max_delay_seconds":(feed["snapshot"] or {}).get("tick_queue_max_delay_seconds"),
               "last_tick_processed_at":(feed["snapshot"] or {}).get("last_tick_processed_at"),
               "tick_worker_running":feed.get("tick_worker_running"),
               "tick_worker_error_count":(feed["snapshot"] or {}).get("tick_worker_error_count"),
               "dropped_ticks":(feed["snapshot"] or {}).get("dropped_ticks", getattr(client,"dropped_ticks",0) if client else 0),
               "history_warmup_complete":history_complete,
               "history_ready":history_ok,
               "history_partial":history_partial,
               "history_seeded_symbols":len(seeded_names),
               "history_cache_seeded_symbols":history_metrics.get("cache_seeded_symbols", 0),
               "history_seeded_symbol_names":seeded_names,
               "history_unseeded_symbol_names":unseeded_names,
               "history_requests_total":history_metrics.get("requests_total", 0),
               "history_rate_limit_count":history_metrics.get("rate_limit_count", 0),
               "history_retry_count":history_metrics.get("retry_count", 0),
               "history_failed_symbols":history_metrics.get("failed_symbols", []),
               "history_pending_symbols":history_metrics.get("pending_symbols", len(unseeded_names)),
               "history_last_success_at":history_metrics.get("last_success_at"),
               "history_request_interval_seconds":history_metrics.get("request_interval_seconds"),
               "history_warmup_elapsed_seconds":history_metrics.get("elapsed_seconds", 0.0),
               "history_warmup_status":history_metrics.get("status", "unknown"),
               "history_next_attempt_at":history_metrics.get("next_attempt_at"),
               "mode":settings.signal_mode}
    return JSONResponse(payload,status_code=200 if ready else 503)

@app.get("/health", include_in_schema=False)
async def health_check(request: Request):
    denied = _authorize_private_endpoint(request)
    if denied is not None:
        return denied
    session = None
    db_status = app_state.get("database_status", "unknown")
    try:
        session = await get_session()
        from sqlalchemy import text
        await session.execute(text("SELECT 1"))
        db_status = "healthy"
        app_state["database_status"] = "healthy"
    except Exception as exc:
        db_status = f"error: {str(exc)[:50]}"
        app_state["database_status"] = "degraded"
    finally:
        if session is not None:
            await session.close()

    client = app_state.get("websocket_client")
    return {
        "status": "ok" if db_status == "healthy" and client and client.is_connected and app_state.get("feed_lock_owned") else "degraded",
        "database": db_status,
        "feed_lock_owned": bool(app_state.get("feed_lock_owned")),
        "websocket": "connected" if client and client.is_connected else "disconnected",
        "websocket_health": client.health_snapshot() if client is not None and callable(getattr(client, "health_snapshot", None)) else None,
        "strategy": "ready" if app_state.get("strategy") else "not_initialized",
        "mode": settings.signal_mode,
        "timezone": settings.timezone,
    }


async def start_websocket():
    """Start authenticated Angel One SmartAPI market data."""
    from config import load_symbol_universe

    provider = str(settings.market_data_provider).lower()
    if "angelone" not in provider and "apiconnect.angelone.in" not in provider:
        logger.error("Unsupported market data provider configured", provider=settings.market_data_provider,
                     supported="Angel One SmartAPI authenticated QUOTE websocket")
        return None

    required = {
        "MARKET_DATA_API_KEY": settings.market_data_api_key,
        "ANGELONE_CLIENT_CODE": settings.angelone_client_code,
        "ANGELONE_PIN": settings.angelone_pin,
        "ANGELONE_TOTP_SECRET": settings.angelone_totp_secret,
    }
    missing = [name for name, value in required.items() if not value]
    if missing:
        logger.error("Angel One adapter disabled; missing Render environment variables", missing=missing)
        return None

    session = None
    symbol_list = []
    try:
        session = await get_session()
        from database.repository import SymbolRepository
        active_symbols = await SymbolRepository(session).get_active_symbols()
        symbol_list = [str(item["symbol"]).upper() for item in active_symbols if item.get("is_active")]
    except Exception as exc:
        logger.warning("Could not read symbols from Neon; using configured fallback", error=str(exc))
    finally:
        if session is not None:
            await session.close()

    if not symbol_list:
        symbol_list = [item.symbol.upper() for item in load_symbol_universe()]
    symbol_list = list(dict.fromkeys(symbol_list))
    if not symbol_list:
        raise RuntimeError("No symbols configured for market data subscription")

    # Keep the live feed bounded for Render Free. Neon order is stable (oldest
    # active entries first); the checked-in fallback contains exactly 75 names.
    configured_count = len(symbol_list)
    symbol_limit = int(settings.max_active_symbols)
    if configured_count > symbol_limit:
        logger.warning("Symbol universe capped for current hosting plan",
                       configured_symbols=configured_count, active_limit=symbol_limit,
                       excluded_symbols=symbol_list[symbol_limit:])
        symbol_list = symbol_list[:symbol_limit]
    logger.info("Starting market feed with bounded symbol universe",
                selected_symbols=len(symbol_list), configured_symbols=configured_count,
                symbol_limit=symbol_limit)

    from market_data.angelone_adapter import AngelOneAdapter
    client = AngelOneAdapter(symbols=symbol_list, on_tick_callback=_on_tick,
                            context_symbols=list(CONTEXT_INDICES))
    app_state["websocket_client"] = client
    try:
        await client.start()
        app_state["is_running"] = True
        return client
    except Exception:
        app_state["websocket_client"] = None
        try:
            await client.stop()
        except Exception:
            pass
        raise


async def _on_tick(message: WebSocketMessage):
    """Keep the tick path free of database and network work."""
    from candles import process_tick_to_candle
    app_state["last_tick_at"] = datetime.now(timezone.utc)
    completed = process_tick_to_candle(
        symbol=message.symbol,
        exchange=message.exchange,
        price=message.price,
        quantity=message.quantity,
        timestamp=message.timestamp,
    )
    if completed is not None:
        _collect(completed)


def _collect(candle: dict):
    app_state["closed_candles"].setdefault(candle["timestamp"], {})[candle["symbol"]] = candle


async def _candle_scheduler():
    """Close bars by the clock, then process each 5-minute bucket as one batch.

    Relative strength needs every symbol and benchmark for the same timestamp,
    so evaluation waits a few seconds after the bar ends.
    """
    from candles.candle_builder import get_candle_builder
    while not app_state["shutdown_event"].is_set():
        try:
            now = datetime.now(ZoneInfo(settings.timezone))
            client = app_state.get("websocket_client")
            # Never close bars by the clock while the feed is unhealthy: they are partial.
            if client is not None and getattr(client, "is_healthy", False):
                for candle in get_candle_builder(settings.ws_timeframe).flush_due(now):
                    _collect(candle)
            pending = app_state["closed_candles"]
            for stamp in sorted(pending):
                if (now - (stamp + BAR)).total_seconds() >= 6.0:
                    await _process_bucket(stamp, pending.pop(stamp))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("Candle processing failed", error=str(exc))
        try:
            await asyncio.wait_for(app_state["shutdown_event"].wait(), timeout=1.0)
        except asyncio.TimeoutError:
            pass


async def _process_bucket(stamp, candles: dict):
    from candles.candle_builder import get_candle_builder
    app_state["last_candle_at"] = stamp
    client, strategy = app_state.get("websocket_client"), app_state.get("strategy")
    database_ok = app_state.get("database_status") == "healthy"
    if database_ok:
        from database.repository import save_market_candles, update_signal_outcomes
        await save_market_candles(list(candles.values()))
        await update_signal_outcomes(candles)
    if strategy is None or client is None or not database_ok:
        return
    builder = get_candle_builder(settings.ws_timeframe)
    histories = {}
    for symbol in candles:
        if _has_seeded_history(client, symbol):
            # Bound the history to this bucket in case a newer bar already closed.
            histories[symbol] = [b for b in builder.history(symbol) if b["timestamp"] <= stamp]
    started = datetime.now(timezone.utc)
    signals = await asyncio.to_thread(strategy.evaluate_bucket, stamp, histories)
    logger.info("Bucket evaluated", bucket=stamp.isoformat(), symbols=len(histories), signals=len(signals),
                seconds=round((datetime.now(timezone.utc) - started).total_seconds(), 2))
    for signal in signals:
        await _persist_signal(signal)


def _has_seeded_history(client, symbol: str) -> bool:
    """Allow a symbol once its own validated history seed is ready."""
    if client is None:
        return False
    seeded = getattr(client, "history_seeded_symbols", set())
    return str(symbol or "").upper() in {str(item).upper() for item in seeded}


async def _persist_signal(signal: Signal):
    """Persist first, then alert through the outbox (signal-only)."""
    stamp = signal.timestamp.astimezone(ZoneInfo(settings.timezone))
    data = {
        "symbol": signal.symbol,
        "exchange": signal.exchange,
        "signal_type": signal.signal_type,
        "engine_name": signal.engine_name,
        "underlying_price": signal.entry,
        "entry_zone": f"Trigger {signal.breakout_level:.2f}",
        "stop_loss": signal.stop_loss,
        "target_1": signal.target_1,
        "target_2": signal.target_2,
        "risk_reward_ratio": 1.0,
        "adx": signal.adx,
        "plus_di": signal.plus_di,
        "minus_di": signal.minus_di,
        "rvol": signal.rvol,
        "atr": signal.atr,
        "true_range": signal.true_range,
        "ema9": signal.ema9,
        "ema21": signal.ema21,
        "vwap": signal.vwap,
        "close_position_pct": signal.close_position,
        "reasons": [f"Score {signal.score} ({signal.grade})"] + signal.reasons,
        "timestamp_utc": stamp.astimezone(timezone.utc),
        "timestamp_kat": stamp,
        "validity": "30-60 minutes; maximum 60 minutes",
        "mode": "SIGNAL_ONLY",
    }
    client = app_state.get("websocket_client")
    option = None
    if client and client.is_connected:
        try:
            option = await asyncio.wait_for(
                client.select_option_contract(signal.symbol, signal.signal_type, signal.entry), timeout=15.0)
        except Exception as exc:
            logger.warning("Option contract suggestion unavailable; retaining underlying signal",
                           symbol=signal.symbol, error=str(exc))
    data["telegram_message"] = _build_telegram_message(signal, option)
    try:
        saved_id = await save_signal_to_db(data)
    except Exception as exc:
        app_state["strategy"].release_signal(signal)
        logger.error("Signal not saved", symbol=signal.symbol, error=str(exc))
        return
    if saved_id is not None:
        logger.info("Signal persisted and queued for Telegram delivery",
                    signal_id=saved_id, symbol=signal.symbol, engine=signal.engine_name)


def _build_telegram_message(signal: Signal, option: dict = None) -> str:
    long_side = signal.signal_type == "CALL"
    side = 1 if long_side else -1
    close_time = (signal.timestamp + BAR).astimezone(ZoneInfo(settings.timezone))
    event = {"SQUEEZE_EXPANSION": "Compression release", "RELATIVE_STRENGTH":
             "Relative leader" if long_side else "Relative laggard"}[signal.engine_name]
    lines = [
        f"{'🟩' if long_side else '🟥'} {signal.engine_name.replace('_', ' ')} | {signal.symbol} | "
        f"{'LONG' if long_side else 'SHORT'} | 5M",
        f"Candle closed {close_time:%d-%b %H:%M} IST",
        f"Score {signal.score} / Grade {signal.grade} | Event: {event}",
        f"Entry reference: {signal.entry:.2f}",
        f"Stop loss: {signal.stop_loss:.2f}",
        f"T1 / T2 / T3: {signal.target_1:.2f} / {signal.target_2:.2f} / {signal.target_3:.2f} (1R/2R/3R)",
        f"Invalid if price trades {'below' if side > 0 else 'above'} {signal.stop_loss:.2f}",
        "Levels are on the underlying, not the option premium.",
        "Confirmations:",
    ]
    lines.extend(f"• {reason}" for reason in signal.reasons)
    if option:
        lines.append(f"Option hint: {option.get('trading_symbol')} | expiry {option.get('expiry')} | "
                     f"lot {option.get('lot_size') or 'n/a'}")
        lines.append("Spread and liquidity are NOT verified.")
        if option.get("premium_ltp") is not None:
            lines.append(f"Option LTP snapshot: {float(option['premium_ltp']):.2f}")
    else:
        lines.append("Option contract: unavailable.")
    lines.append("Signal only. No orders placed. No guaranteed outcome.")
    return "\n".join(lines)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8080")),
                log_level=str(getattr(settings, "log_level", "INFO")).lower())

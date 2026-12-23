"""
Database Repository Module - Signal persistence and retrieval.

Implements Neon PostgreSQL operations via SQLAlchemy 2.x async
with connection pooling, SSL, and retry handling.
"""

import json
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from typing import List, Optional, Dict, Any

import structlog
from sqlalchemy import select, desc, func, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine, async_sessionmaker

from config import settings
from database.models import SignalHistory, SignalOutcome, SymbolConfig, BotHealthState, ReconnectState, TelegramOutbox, MarketCandle
from database.outcomes import resolve_signal_exit

logger = structlog.getLogger(__name__)


# Database engine with connection pooling for Neon
_engine = None
_session_maker = None


def get_db_engine():
    """Get or create async database engine.

    Uses Neon PostgreSQL with:
    - Connection pooling (pooled connection string)
    - SSL (sslmode=require)
    - Channel binding for security
    - Appropriate pool size for Render Free constraints
    """
    global _engine
    if _engine is None:
        database_url = settings.database_url

        # Neon always uses SSL
        # Ensure sslmode=require is in URL
        if "sslmode=" not in database_url:
            separator = "&" if "?" in database_url else "?"
            database_url += f"{separator}sslmode=require"

        _engine = create_async_engine(
            database_url,
            pool_size=settings.sqlalchemy_pool_size,
            max_overflow=settings.sqlalchemy_max_overflow,
            pool_timeout=settings.sqlalchemy_pool_timeout,
            pool_recycle=300,  # Recycle connections every 5 minutes (Neon-friendly)
            pool_pre_ping=True,  # Test connection before use
            echo=False,
        )

        logger.info(
            "Database engine created",
            pool_size=settings.sqlalchemy_pool_size,
            max_overflow=settings.sqlalchemy_max_overflow,
        )

    return _engine


def get_session_maker():
    """Get async session maker."""
    global _session_maker
    if _session_maker is None:
        engine = get_db_engine()
        _session_maker = async_sessionmaker(
            engine,
            class_=AsyncSession,
            expire_on_commit=False,
        )

    return _session_maker


async def close_database():
    """Dispose the async pool during graceful application shutdown."""
    global _engine, _session_maker
    if _engine is not None:
        await _engine.dispose()
        _engine = None
        _session_maker = None


async def init_database():
    """Initialize database tables (create if not exists).

    This is a simple initialization used during first startup.
    For production, use migrations instead.
    """
    from database.models import Base

    engine = get_db_engine()

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    logger.info("Database tables initialized")


async def get_session() -> AsyncSession:
    """Get a new database session.

    Returns:
        AsyncSession instance
    """
    return get_session_maker()()


class SignalRepository:
    """Repository for signal history operations."""

    def __init__(self, session: AsyncSession):
        self.session = session

    async def save_signal(self, signal_data: Dict[str, Any]) -> Optional[int]:
        """Atomically persist a signal and its Telegram outbox row.

        Returns None only for a true unique-key duplicate. Database failures
        are raised so callers can distinguish retryable failures from duplicates.
        """
        values = {
            "symbol":signal_data["symbol"], "exchange":signal_data.get("exchange","NFO"),
            "signal_type":signal_data["signal_type"], "engine_name":signal_data["engine_name"],
            "underlying_price":signal_data["underlying_price"], "entry_zone":signal_data.get("entry_zone"),
            "stop_loss":signal_data["stop_loss"], "target_1":signal_data["target_1"],
            "target_2":signal_data["target_2"], "risk_reward_ratio":signal_data["risk_reward_ratio"],
            "adx":signal_data["adx"], "plus_di":signal_data["plus_di"], "minus_di":signal_data["minus_di"],
            "rvol":signal_data["rvol"], "atr":signal_data["atr"], "true_range":signal_data["true_range"],
            "ema9":signal_data["ema9"], "ema21":signal_data["ema21"], "vwap":signal_data["vwap"],
            "close_position_pct":signal_data["close_position_pct"],
            "reasons":json.dumps(signal_data.get("reasons",[])),
            "timestamp_utc":signal_data["timestamp_utc"],
            "timestamp_kat":signal_data.get("timestamp_kat",signal_data["timestamp_utc"]),
            "validity":signal_data.get("validity","Next 5-minute candle"),
            "mode":signal_data.get("mode","SIGNAL_ONLY"),
        }
        try:
            stmt = insert(SignalHistory).values(**values).on_conflict_do_nothing(
                index_elements=["symbol","signal_type","signal_grade","timestamp_utc"]
            ).returning(SignalHistory.id)
            result = await self.session.execute(stmt)
            signal_id = result.scalar_one_or_none()
            if signal_id is None:
                await self.session.rollback()
                logger.info("Duplicate signal suppressed by unique constraint",
                            symbol=signal_data.get("symbol"),timestamp=signal_data.get("timestamp_utc"))
                return None
            self.session.add(SignalOutcome(signal_id=signal_id,status="PENDING",mfe=0.0,mae=0.0))
            if signal_data.get("telegram_message"):
                self.session.add(TelegramOutbox(signal_id=signal_id,
                    message=str(signal_data["telegram_message"]),status="queued",attempts=0))
            await self.session.commit()
            logger.info("Signal and Telegram outbox saved atomically",signal_id=signal_id,
                        symbol=signal_data["symbol"])
            return signal_id
        except Exception as exc:
            await self.session.rollback()
            logger.error("Signal persistence failed; caller may safely retry",
                         error=str(exc),symbol=signal_data.get("symbol"))
            raise

    async def exists_signal(self, signal_data: Dict[str, Any]) -> bool:
        """Check if a signal already exists (deduplication).

        Args:
            signal_data: Signal data dict

        Returns:
            True if signal exists, False otherwise
        """
        try:
            stmt = select(SignalHistory).where(
                SignalHistory.symbol == signal_data["symbol"],
                SignalHistory.signal_type == signal_data["signal_type"],
                SignalHistory.engine_name == signal_data["engine_name"],
                SignalHistory.timestamp_utc == signal_data["timestamp_utc"],
            )

            result = await self.session.execute(stmt)
            existing = result.scalar_one_or_none()

            return existing is not None

        except Exception as e:
            logger.error(
                "Failed to check signal existence",
                error=str(e),
            )
            return False

    async def get_signals(
        self,
        symbol: Optional[str] = None,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        engine_name: Optional[str] = None,
        limit: int = 100,
    ) -> List[dict]:
        """Query signals with filters.

        Args:
            symbol: Filter by symbol
            start_date: Start of date range (UTC)
            end_date: End of date range (UTC)
            engine_name: Filter by engine identifier
            limit: Max results to return

        Returns:
            List of signal dicts
        """
        try:
            stmt = select(SignalHistory)

            if symbol:
                stmt = stmt.where(SignalHistory.symbol == symbol)

            if start_date:
                stmt = stmt.where(SignalHistory.timestamp_utc >= start_date)

            if end_date:
                stmt = stmt.where(SignalHistory.timestamp_utc <= end_date)

            if engine_name:
                stmt = stmt.where(SignalHistory.engine_name == engine_name)

            stmt = stmt.order_by(desc(SignalHistory.timestamp_utc)).limit(limit)

            result = await self.session.execute(stmt)
            signals = result.scalars().all()

            return [sig.to_dict() for sig in signals]

        except Exception as e:
            logger.error("Failed to query signals", error=str(e))
            return []

    async def get_signal_count(
        self,
        symbol: Optional[str] = None,
        engine_name: Optional[str] = None,
    ) -> int:
        """Count signals with filters.

        Args:
            symbol: Filter by symbol
            engine_name: Filter by engine identifier

        Returns:
            Signal count
        """
        try:
            stmt = select(func.count(SignalHistory.id))

            if symbol:
                stmt = stmt.where(SignalHistory.symbol == symbol)

            if engine_name:
                stmt = stmt.where(SignalHistory.engine_name == engine_name)

            result = await self.session.execute(stmt)
            count = result.scalar()

            return count or 0

        except Exception as e:
            logger.error("Failed to count signals", error=str(e))
            return 0


class SymbolRepository:
    """Repository for symbol universe operations."""

    def __init__(self, session: AsyncSession):
        self.session = session

    async def get_active_symbols(self) -> List[dict]:
        """Get all active symbols from database.

        Returns:
            List of symbol dicts
        """
        try:
            stmt = select(SymbolConfig).where(SymbolConfig.is_active == True).order_by(SymbolConfig.id.asc())

            result = await self.session.execute(stmt)
            symbols = result.scalars().all()

            return [sym.to_dict() for sym in symbols]

        except Exception as e:
            logger.error("Failed to get active symbols", error=str(e))
            return []

    async def add_symbol(self, symbol_data: Dict[str, Any]) -> Optional[int]:
        """Add a new symbol to the universe.

        Args:
            symbol_data: Symbol configuration dict

        Returns:
            Database ID or None if error
        """
        try:
            symbol = SymbolConfig(
                symbol=symbol_data["symbol"],
                expiry=symbol_data.get("expiry"),
                strike=symbol_data.get("strike"),
                option_type=symbol_data.get("option_type"),
                lot_size=symbol_data.get("lot_size"),
                tick_size=symbol_data.get("tick_size"),
                is_active=symbol_data.get("is_active", True),
            )

            async with self.session.begin():
                self.session.add(symbol)
                await self.session.flush()
                symbol_id = symbol.id

            logger.info(
                "Symbol added to universe",
                symbol_id=symbol_id,
                symbol=symbol.symbol,
            )

            return symbol_id

        except Exception as e:
            logger.error("Failed to add symbol", error=str(e))
            await self.session.rollback()
            return None


class HealthRepository:
    """Repository for bot health state operations."""

    def __init__(self, session: AsyncSession):
        self.session = session

    async def update_heartbeat(self, memory_mb: float, cpu_pct: float):
        """Update bot heartbeat with current metrics.

        Args:
            memory_mb: Current memory usage
            cpu_pct: Current CPU usage
        """
        try:
            # Get existing health record (singleton)
            stmt = select(BotHealthState).limit(1)
            result = await self.session.execute(stmt)
            health = result.scalar_one_or_none()

            if health is None:
                health = BotHealthState()
                self.session.add(health)

            health.last_heartbeat = datetime.now(timezone.utc)
            health.memory_usage_mb = memory_mb
            health.cpu_usage_pct = cpu_pct
            health.is_running = True
            await self.session.commit()

        except Exception as e:
            logger.error("Failed to update heartbeat", error=str(e))
            await self.session.rollback()

    async def record_signal_time(self):
        """Record last signal timestamp."""
        try:
            stmt = select(BotHealthState).limit(1)
            result = await self.session.execute(stmt)
            health = result.scalar_one_or_none()

            if health:
                health.last_signal_at = datetime.now(timezone.utc)
                await self.session.commit()

        except Exception as e:
            logger.error("Failed to record signal time", error=str(e))
            await self.session.rollback()


# Utility functions for quick access
async def get_signal_history(
    symbol: Optional[str] = None, limit: int = 100
) -> List[dict]:
    """Get signal history (utility function).

    Args:
        symbol: Filter by symbol
        limit: Max results

    Returns:
        List of signal dicts
    """
    session = await get_session()
    try:
        repo = SignalRepository(session)
        return await repo.get_signals(symbol=symbol, limit=limit)
    finally:
        await session.close()


async def save_signal_to_db(signal_data: Dict[str, Any]) -> Optional[int]:
    """Save signal to database (utility function).

    Args:
        signal_data: Signal data dict

    Returns:
        Database ID or None
    """
    session = await get_session()
    try:
        repo = SignalRepository(session)
        return await repo.save_signal(signal_data)
    finally:
        await session.close()

async def get_pending_telegram_outbox(limit: int = 10) -> List[dict]:
    """Fetch queued alerts for the single-instance delivery worker."""
    session = await get_session()
    try:
        stmt = select(TelegramOutbox).where(
            TelegramOutbox.status == "queued"
        ).order_by(TelegramOutbox.created_at).limit(max(1, min(limit, 50)))
        result = await session.execute(stmt)
        rows = result.scalars().all()
        return [{"id": row.id, "signal_id": row.signal_id, "message": row.message,
                 "attempts": row.attempts} for row in rows]
    finally:
        await session.close()


async def expire_stale_telegram_outbox(max_age_minutes: int = 15) -> None:
    """An intraday alert delivered late (after an outage or restart) is misleading."""
    session = await get_session()
    try:
        cutoff = datetime.now(timezone.utc) - timedelta(minutes=max_age_minutes)
        await session.execute(update(TelegramOutbox).where(
            TelegramOutbox.status == "queued", TelegramOutbox.created_at < cutoff
        ).values(status="expired"))
        await session.commit()
    finally:
        await session.close()


async def mark_telegram_outbox_sent(outbox_id: int) -> bool:
    session = await get_session()
    try:
        row = await session.get(TelegramOutbox, outbox_id)
        if row is None:
            return False
        row.status = "sent"
        row.sent_at = datetime.now(timezone.utc)
        row.last_error = None
        await session.commit()
        return True
    except Exception as exc:
        logger.error("Failed marking Telegram outbox sent", outbox_id=outbox_id, error=str(exc))
        await session.rollback()
        return False
    finally:
        await session.close()


async def mark_telegram_outbox_failed(outbox_id: int, error: str) -> bool:
    session = await get_session()
    try:
        row = await session.get(TelegramOutbox, outbox_id)
        if row is None:
            return False
        row.attempts = int(row.attempts or 0) + 1
        row.last_error = str(error)[:1000]
        row.status = "dead" if row.attempts >= 5 else "queued"
        await session.commit()
        return True
    except Exception as exc:
        logger.error("Failed marking Telegram outbox failed", outbox_id=outbox_id, error=str(exc))
        await session.rollback()
        return False
    finally:
        await session.close()


async def update_signal_outcomes(candles: Dict[str, Dict[str, Any]], histories: Optional[Dict[str, list]] = None) -> int:
    """Update pending outcomes from one bucket of completed candles (one query).

    Each outcome is evaluated only against its own symbol's candle. Same-candle
    stop/target ambiguity is resolved conservatively in favor of SL. Outcomes
    are analytics only and do not trigger orders.
    """
    if not candles:
        return 0
    histories = histories or {}

    session = await get_session()
    try:
        stamp = next(iter(candles.values()))["timestamp"]
        stamp_utc = stamp.astimezone(timezone.utc)
        tz = ZoneInfo(settings.timezone)
        session_date = stamp.astimezone(tz).date()
        stmt = select(SignalOutcome, SignalHistory).join(
            SignalHistory, SignalHistory.id == SignalOutcome.signal_id
        ).where(
            SignalHistory.symbol.in_(list(candles)),
            SignalOutcome.status == "PENDING",
            SignalHistory.timestamp_utc < stamp_utc,
        ).order_by(SignalHistory.timestamp_utc.asc()).limit(200)

        rows = (await session.execute(stmt)).all()
        changed = 0

        for outcome, signal in rows:
            # Intraday signals never carry into another session.
            if signal.timestamp_utc.astimezone(tz).date() != session_date:
                outcome.status = "EXPIRED"
                outcome.exit_reason = "SESSION_END"
                outcome.closed_at = stamp_utc
                changed += 1
                continue

            candle = candles.get(signal.symbol)
            if candle is None:
                # A partial bucket must never borrow another symbol's OHLC.
                continue

            high = float(candle["high"])
            low = float(candle["low"])
            opn = float(candle["open"])
            close = float(candle["close"])
            is_call = signal.signal_type == "CALL"
            sl = float(signal.stop_loss)
            t1 = float(signal.target_1)
            t2 = float(signal.target_2)

            if outcome.entry_price is None:
                # If the next bar opens beyond the structural stop or first
                # target, no valid entry exists; exclude it from win/loss stats.
                stop_already_breached = (opn <= sl) if is_call else (opn >= sl)
                target_already_reached = (opn >= t1) if is_call else (opn <= t1)
                if stop_already_breached or target_already_reached:
                    outcome.status = "SKIPPED"
                    outcome.exit_reason = (
                        "GAP_THROUGH_SL" if stop_already_breached else "GAP_THROUGH_TP1"
                    )
                    outcome.closed_at = stamp_utc
                    changed += 1
                    continue
                outcome.entry_price = opn
                outcome.opened_at = stamp_utc

            entry = float(outcome.entry_price)
            risk = abs(entry - sl)
            if risk <= 0:
                outcome.status = "SKIPPED"
                outcome.exit_reason = "INVALID_RISK"
                outcome.closed_at = stamp_utc
                changed += 1
                continue

            favorable = max(0.0, high - entry) if is_call else max(0.0, entry - low)
            adverse = max(0.0, entry - low) if is_call else max(0.0, high - entry)
            outcome.mfe = max(float(outcome.mfe or 0.0), favorable)
            outcome.mae = max(float(outcome.mae or 0.0), adverse)
            elapsed = stamp_utc - outcome.opened_at if outcome.opened_at else timedelta(0)

            # Use the same stop/target prices that were sent in the alert.
            reason, exit_price = resolve_signal_exit(
                signal.signal_type, opn, high, low, sl, t1, t2
            )
            if reason:
                signed = (exit_price - entry) if is_call else (entry - exit_price)
                outcome.status = "LOSS" if reason == "SL" else "WIN"
                outcome.exit_reason = reason
                outcome.exit_price = exit_price
                outcome.r_multiple = signed / risk
                outcome.closed_at = stamp_utc
            else:
                from strategies.trade_management import find_choch_exit, should_exit_no_progress
                history = histories.get(signal.symbol, [])
                choch, _protected_swing = find_choch_exit(
                    history, outcome.opened_at, signal.signal_type,
                    float(getattr(signal, "atr", 0.0) or 0.0),
                    buffer_atr=0.1, left=2, right=2,
                )
                elapsed = stamp_utc - outcome.opened_at if outcome.opened_at else timedelta(0)
                signed = (close - entry) if is_call else (entry - close)
                if choch:
                    outcome.status = "WIN" if signed > 0 else "LOSS"
                    outcome.exit_reason = "CHOCH"
                    outcome.exit_price = close
                    outcome.r_multiple = signed / risk
                    outcome.closed_at = stamp_utc
                elif should_exit_no_progress(
                    elapsed.total_seconds() / 60.0, float(outcome.mfe or 0.0),
                    risk, signed, review_minutes=30, required_mfe_r=0.5,
                ):
                    outcome.status = "WIN" if signed > 0 else "LOSS"
                    outcome.exit_reason = "NO_PROGRESS"
                    outcome.exit_price = close
                    outcome.r_multiple = signed / risk
                    outcome.closed_at = stamp_utc
                elif elapsed >= timedelta(minutes=min(settings.max_holding_minutes, 60)):
                    outcome.status = "WIN" if signed > 0 else "LOSS"
                    outcome.exit_reason = "TIME"
                    outcome.exit_price = close
                    outcome.r_multiple = signed / risk
                    outcome.closed_at = stamp_utc
                elif (stamp + timedelta(minutes=5)).astimezone(tz).time() >= settings.market_close_time:
                    outcome.status = "WIN" if signed > 0 else "LOSS"
                    outcome.exit_reason = "SESSION_END"
                    outcome.exit_price = close
                    outcome.r_multiple = signed / risk
                    outcome.closed_at = stamp_utc

            # Reuse the durable row, but send an exit-only update. Replaying the
            # original entry text after it was already delivered creates duplicate,
            # misleading entry alerts. A queued entry that has gone stale is also
            # superseded by the current exit state.
            if outcome.status in {"WIN", "LOSS"} and outcome.exit_reason and hasattr(session, "scalar"):
                outbox = await session.scalar(
                    select(TelegramOutbox)
                    .where(TelegramOutbox.signal_id == signal.id)
                    .with_for_update()
                )
                if outbox and outbox.status in {"queued", "sent"}:
                    outbox.message = (
                        f"📤 TRADE EXIT | {signal.symbol} | {signal.signal_type}\n"
                        f"Reason: {outcome.exit_reason}\n"
                        f"Underlying exit: {float(outcome.exit_price):.2f}\n"
                        f"Realised result: {float(outcome.r_multiple):+.2f}R\n"
                        f"Holding period: {elapsed.total_seconds() / 60:.0f} min\n"
                        "Signal only. No orders placed."
                    )
                    outbox.status = "queued"
                    outbox.attempts = 0
                    outbox.last_error = None
                    outbox.sent_at = None
                    outbox.created_at = datetime.now(timezone.utc)

            changed += 1

        if changed:
            await session.commit()
        return changed
    except Exception as exc:
        await session.rollback()
        logger.error("Signal outcome update failed", error=str(exc))
        return 0
    finally:
        await session.close()


async def get_signal_analytics() -> dict:
    """Return compact signal and outcome aggregates for monitoring."""
    session = await get_session()
    try:
        total = await session.scalar(select(func.count(SignalHistory.id)))
        engine_rows = (await session.execute(select(SignalHistory.engine_name, func.count(SignalHistory.id)).group_by(SignalHistory.engine_name))).all()
        direction_rows = (await session.execute(select(SignalHistory.signal_type, func.count(SignalHistory.id)).group_by(SignalHistory.signal_type))).all()
        outcome_rows = (await session.execute(select(SignalOutcome.status, func.count(SignalOutcome.id)).group_by(SignalOutcome.status))).all()
        closed_rows = (await session.execute(select(SignalOutcome.r_multiple, SignalOutcome.mfe, SignalOutcome.mae)
            .where(SignalOutcome.status.in_(["WIN","LOSS"])))).all()
        r_values = [float(row[0]) for row in closed_rows if row[0] is not None]
        wins = sum(1 for value in r_values if value > 0)
        gross_profit = sum(value for value in r_values if value > 0)
        gross_loss = -sum(value for value in r_values if value < 0)
        avg_mfe = sum(float(row[1] or 0.0) for row in closed_rows)/len(closed_rows) if closed_rows else None
        avg_mae = sum(float(row[2] or 0.0) for row in closed_rows)/len(closed_rows) if closed_rows else None
        return {"signals_total":int(total or 0),
                "by_engine":{str(k):int(v) for k,v in engine_rows},
                "by_direction":{str(k):int(v) for k,v in direction_rows},
                "outcomes":{str(k):int(v) for k,v in outcome_rows},
                "closed_outcomes":len(r_values),
                "win_rate_pct":round(wins/len(r_values)*100.0,2) if r_values else None,
                "net_r":round(sum(r_values),3) if r_values else None,
                "average_r":round(sum(r_values)/len(r_values),3) if r_values else None,
                "profit_factor":round(gross_profit/gross_loss,3) if gross_loss > 0 else None,
                "average_mfe_points":round(avg_mfe,3) if avg_mfe is not None else None,
                "average_mae_points":round(avg_mae,3) if avg_mae is not None else None,
                "costs_included":False,
                "outcome_basis":"underlying next-candle-open entry; fixed structural stop and 1R/2R target levels; gap-through-stop/target entries skipped; maximum 60-minute time exit; same-candle SL/target ambiguity resolves to SL"}
    finally:
        await session.close()

async def upsert_market_candles(symbol: str, exchange: str, rows: list) -> int:
    """Persist validated completed OHLCV candles; duplicate timestamps are safely updated."""
    from zoneinfo import ZoneInfo
    from math import isfinite

    records = []
    tz = ZoneInfo(settings.timezone)
    for row in rows or []:
        try:
            if isinstance(row, dict):
                stamp = row.get("timestamp")
                values = [row.get("open"), row.get("high"), row.get("low"),
                          row.get("close"), row.get("volume", 0)]
            else:
                if len(row) < 6:
                    continue
                stamp, *values = row[:6]
            if isinstance(stamp, str):
                stamp = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
            if not isinstance(stamp, datetime):
                continue
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=tz)
            opn, high, low, close, volume = [float(value) for value in values]
            if not all(isfinite(value) for value in (opn, high, low, close, volume)):
                continue
            if min(opn, high, low, close) <= 0 or volume < 0:
                continue
            if high < max(opn, close, low) or low > min(opn, close, high):
                continue
            records.append({
                "symbol": str(symbol).upper(), "exchange": str(exchange).upper(),
                "timestamp": stamp, "open": opn, "high": high, "low": low,
                "close": close, "volume": volume,
            })
        except (TypeError, ValueError, OverflowError):
            continue
    if not records:
        return 0

    # PostgreSQL rejects a single ON CONFLICT statement that contains the same
    # unique key more than once; collapse duplicate vendor timestamps first.
    unique_records = {}
    for record in records:
        unique_records[(record["symbol"], record["exchange"], record["timestamp"])] = record
    records = list(unique_records.values())

    session = None
    try:
        session = await get_session()
        stmt = insert(MarketCandle).values(records)
        stmt = stmt.on_conflict_do_update(
            index_elements=["symbol", "exchange", "timestamp"],
            set_={
                "open": stmt.excluded.open,
                "high": stmt.excluded.high,
                "low": stmt.excluded.low,
                "close": stmt.excluded.close,
                "volume": stmt.excluded.volume,
                "updated_at": datetime.now(timezone.utc),
            },
        )
        await session.execute(stmt)
        await session.commit()
        return len(records)
    except Exception as exc:
        if session is not None:
            await session.rollback()
        logger.warning("Completed candle persistence failed; live processing continues",
                       symbol=symbol, error=str(exc))
        return 0
    finally:
        if session is not None:
            await session.close()


async def save_market_candle(candle: Dict[str, Any]) -> bool:
    """Persist one live completed candle without blocking signal evaluation on DB errors."""
    symbol = str(candle.get("symbol") or "").upper()
    if not symbol or candle.get("timestamp") is None:
        return False
    saved = await upsert_market_candles(symbol, str(candle.get("exchange") or "NSE"), [candle])
    return saved > 0


async def load_market_candle_history(symbols: list, since: datetime) -> Dict[str, list]:
    """Load recent durable completed candles for safe indicator/VWAP recovery."""
    names = sorted({str(item).upper() for item in symbols if item})
    if not names:
        return {}
    session = await get_session()
    try:
        stmt = select(MarketCandle).where(
            MarketCandle.symbol.in_(names),
            MarketCandle.exchange == "NSE",
            MarketCandle.timestamp >= since,
        ).order_by(MarketCandle.symbol.asc(), MarketCandle.timestamp.asc())
        result = await session.execute(stmt)
        history: Dict[str, list] = {}
        for item in result.scalars().all():
            history.setdefault(item.symbol.upper(), []).append([
                item.timestamp.isoformat(), item.open, item.high, item.low,
                item.close, item.volume,
            ])
        return history
    finally:
        await session.close()


async def save_market_candles(candles: list) -> None:
    """Persist one bucket of live completed candles in a single statement."""
    records = [{key: c[key] for key in ("symbol", "exchange", "timestamp", "open", "high", "low", "close", "volume")}
               for c in candles]
    if not records:
        return
    session = None
    try:
        session = await get_session()
        stmt = insert(MarketCandle).values(records)
        stmt = stmt.on_conflict_do_update(
            index_elements=["symbol", "exchange", "timestamp"],
            set_={name: getattr(stmt.excluded, name) for name in ("open", "high", "low", "close", "volume")})
        await session.execute(stmt)
        await session.commit()
    except Exception as exc:
        if session is not None:
            await session.rollback()
        logger.warning("Candle batch persistence failed; live processing continues", error=str(exc))
    finally:
        if session is not None:
            await session.close()

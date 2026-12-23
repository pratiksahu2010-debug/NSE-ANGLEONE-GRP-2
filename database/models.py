"""
Database Models Module - SQLAlchemy 2.x async models for NSE F&O Signal Bot.

Defines database models for:
- Signal history (for deduplication and analysis)
- Symbol universe configuration
- Bot health state
- Reconnection state
"""

import os
from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import (
    Column,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
    Index,
    Boolean,
)
from sqlalchemy.ext.asyncio import AsyncAttrs
from sqlalchemy.orm import declarative_base

Base = declarative_base()


class SignalHistory(Base, AsyncAttrs):
    """Signal history model for persistent storage and deduplication.

    Stores every generated signal for:
    - Deduplication prevention
    - Backtesting analysis
    - Performance monitoring
    - Audit trail
    """

    __tablename__ = "signal_history"

    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String(20), nullable=False, index=True)
    exchange = Column(String(10), nullable=False, default="NFO")
    signal_type = Column(String(10), nullable=False)  # "CALL" or "PUT"
    engine_name = Column("signal_grade", String(32), nullable=False, default="SQUEEZE_EXPANSION")  # Physical column retained for existing Neon databases
    underlying_price = Column(Float, nullable=False)
    entry_zone = Column(String(50), nullable=True)
    stop_loss = Column(Float, nullable=False)
    target_1 = Column(Float, nullable=False)
    target_2 = Column(Float, nullable=False)
    risk_reward_ratio = Column(Float, nullable=False)
    adx = Column(Float, nullable=False)
    plus_di = Column(Float, nullable=False)
    minus_di = Column(Float, nullable=False)
    rvol = Column(Float, nullable=False)
    atr = Column(Float, nullable=False)
    true_range = Column(Float, nullable=False)
    ema9 = Column(Float, nullable=False)
    ema21 = Column(Float, nullable=False)
    vwap = Column(Float, nullable=False)
    close_position_pct = Column(Float, nullable=False)
    reasons = Column(Text, nullable=True)  # JSON string
    timestamp_utc = Column(DateTime(timezone=True), nullable=False, index=True)
    timestamp_kat = Column(DateTime(timezone=True), nullable=False)
    validity = Column(String(50), nullable=True, default="Next 5-minute candle")
    mode = Column(String(20), nullable=False, default="SIGNAL_ONLY")

    # Composite index for deduplication
    __table_args__ = (
        Index(
            "uq_signal_dedup",
            "symbol",
            "signal_type",
            "signal_grade",
            "timestamp_utc",
            unique=True,
        ),
    )

    def to_dict(self) -> dict:
        """Convert model to dictionary."""
        return {
            "id": self.id,
            "symbol": self.symbol,
            "exchange": self.exchange,
            "signal_type": self.signal_type,
            "engine_name": self.engine_name,
            "underlying_price": self.underlying_price,
            "entry_zone": self.entry_zone,
            "stop_loss": self.stop_loss,
            "target_1": self.target_1,
            "target_2": self.target_2,
            "risk_reward_ratio": self.risk_reward_ratio,
            "adx": self.adx,
            "plus_di": self.plus_di,
            "minus_di": self.minus_di,
            "rvol": self.rvol,
            "atr": self.atr,
            "true_range": self.true_range,
            "ema9": self.ema9,
            "ema21": self.ema21,
            "vwap": self.vwap,
            "close_position_pct": self.close_position_pct,
            "reasons": self.reasons,
            "timestamp_utc": self.timestamp_utc.isoformat()
            if self.timestamp_utc
            else None,
            "timestamp_kat": self.timestamp_kat.isoformat()
            if self.timestamp_kat
            else None,
            "validity": self.validity,
            "mode": self.mode,
        }


class SymbolConfig(Base, AsyncAttrs):
    """Symbol universe configuration model.

    Stores the configurable F&O symbol watchlist in the database
    for persistence and easy management.
    """

    __tablename__ = "symbol_config"

    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String(20), nullable=False, unique=True, index=True)
    expiry = Column(String(20), nullable=True)
    strike = Column(Float, nullable=True)
    option_type = Column(String(10), nullable=True)  # "CE" or "PE"
    lot_size = Column(Integer, nullable=True)
    tick_size = Column(Float, nullable=True)
    is_active = Column(Boolean, nullable=False, default=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))
    updated_at = Column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow, onupdate=lambda: datetime.now(timezone.utc)
    )

    # Index for active symbols query
    __table_args__ = (
        Index("ix_symbol_active", "is_active", "symbol"),
    )

    def to_dict(self) -> dict:
        """Convert model to dictionary."""
        return {
            "id": self.id,
            "symbol": self.symbol,
            "expiry": self.expiry,
            "strike": self.strike,
            "option_type": self.option_type,
            "lot_size": self.lot_size,
            "tick_size": self.tick_size,
            "is_active": self.is_active,
        }


class BotHealthState(Base, AsyncAttrs):
    """Bot health state model for monitoring and restart recovery.

    Tracks bot state for graceful shutdown and restart recovery.
    """

    __tablename__ = "bot_health"

    id = Column(Integer, primary_key=True, autoincrement=True)
    is_running = Column(Boolean, nullable=False, default=True)
    last_heartbeat = Column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
    uptime_start = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)
    memory_usage_mb = Column(Float, nullable=True)
    cpu_usage_pct = Column(Float, nullable=True)
    consecutive_errors = Column(Integer, nullable=False, default=0)
    last_signal_at = Column(DateTime(timezone=True), nullable=True)
    last_candle_at = Column(DateTime(timezone=True), nullable=True)

    # Singleton pattern - only one row
    __table_args__ = (
        Index("ux_bot_single", "id", unique=True),
    )

    def to_dict(self) -> dict:
        """Convert model to dictionary."""
        return {
            "id": self.id,
            "is_running": self.is_running,
            "last_heartbeat": self.last_heartbeat.isoformat()
            if self.last_heartbeat
            else None,
            "uptime_start": self.uptime_start.isoformat()
            if self.uptime_start
            else None,
            "memory_usage_mb": self.memory_usage_mb,
            "cpu_usage_pct": self.cpu_usage_pct,
            "consecutive_errors": self.consecutive_errors,
            "last_signal_at": self.last_signal_at.isoformat()
            if self.last_signal_at
            else None,
            "last_candle_at": self.last_candle_at.isoformat()
            if self.last_candle_at
            else None,
        }


class ReconnectState(Base, AsyncAttrs):
    """WebSocket reconnection state model.

    Tracks WebSocket connection state for recovery after restarts.
    """

    __tablename__ = "reconnect_state"

    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String(20), nullable=False, index=True)
    last_subscribed = Column(DateTime(timezone=True), nullable=True)
    last_candle_processed = Column(
        DateTime(timezone=True), nullable=True
    )
    last_successful_signal = Column(DateTime(timezone=True), nullable=True)
    reconnect_attempts = Column(Integer, nullable=False, default=0)
    last_reconnect_at = Column(DateTime(timezone=True), nullable=True)
    is_connected = Column(Boolean, nullable=False, default=False)

    # Composite index
    __table_args__ = (
        Index("ux_reconnect_symbol", "symbol", "is_connected"),
    )

    def to_dict(self) -> dict:
        """Convert model to dictionary."""
        return {
            "id": self.id,
            "symbol": self.symbol,
            "last_subscribed": (
                self.last_subscribed.isoformat() if self.last_subscribed else None
            ),
            "last_candle_processed": (
                self.last_candle_processed.isoformat()
                if self.last_candle_processed
                else None
            ),
            "last_successful_signal": (
                self.last_successful_signal.isoformat()
                if self.last_successful_signal
                else None
            ),
            "reconnect_attempts": self.reconnect_attempts,
            "last_reconnect_at": (
                self.last_reconnect_at.isoformat()
                if self.last_reconnect_at
                else None
            ),
            "is_connected": self.is_connected,
        }


class TelegramOutbox(Base, AsyncAttrs):
    """Durable Telegram delivery queue tied atomically to saved signals."""

    __tablename__ = "telegram_outbox"

    id = Column(Integer, primary_key=True, autoincrement=True)
    signal_id = Column(Integer, ForeignKey("signal_history.id", ondelete="CASCADE"),
                        nullable=False, unique=True, index=True)
    message = Column(Text, nullable=False)
    status = Column(String(16), nullable=False, default="queued", index=True)
    attempts = Column(Integer, nullable=False, default=0)
    last_error = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False,
                        default=lambda: datetime.now(timezone.utc))
    claimed_at = Column(DateTime(timezone=True), nullable=True)
    sent_at = Column(DateTime(timezone=True), nullable=True)


class SignalOutcome(Base, AsyncAttrs):
    """Observed underlying-price outcome for a signal; never places orders."""
    __tablename__ = "signal_outcome"

    id = Column(Integer, primary_key=True, autoincrement=True)
    signal_id = Column(Integer, ForeignKey("signal_history.id", ondelete="CASCADE"),
                       nullable=False, unique=True, index=True)
    status = Column(String(16), nullable=False, default="PENDING", index=True)
    entry_price = Column(Float, nullable=True)
    exit_price = Column(Float, nullable=True)
    exit_reason = Column(String(16), nullable=True)
    r_multiple = Column(Float, nullable=True)
    mfe = Column(Float, nullable=False, default=0.0)
    mae = Column(Float, nullable=False, default=0.0)
    opened_at = Column(DateTime(timezone=True), nullable=True)
    closed_at = Column(DateTime(timezone=True), nullable=True)
    updated_at = Column(DateTime(timezone=True), nullable=False,
                        default=lambda: datetime.now(timezone.utc),
                        onupdate=lambda: datetime.now(timezone.utc))

class MarketCandle(Base, AsyncAttrs):
    """Durable completed OHLCV candles used to recover indicators after restarts."""

    __tablename__ = "market_candle"

    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String(30), nullable=False)
    exchange = Column(String(10), nullable=False, default="NSE")
    timestamp = Column(DateTime(timezone=True), nullable=False)
    open = Column(Float, nullable=False)
    high = Column(Float, nullable=False)
    low = Column(Float, nullable=False)
    close = Column(Float, nullable=False)
    volume = Column(Float, nullable=False, default=0.0)
    updated_at = Column(DateTime(timezone=True), nullable=False,
                        default=lambda: datetime.now(timezone.utc),
                        onupdate=lambda: datetime.now(timezone.utc))

    __table_args__ = (
        Index("uq_market_candle_symbol_exchange_timestamp",
              "symbol", "exchange", "timestamp", unique=True),
    )

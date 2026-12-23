"""Regression tests for per-symbol pending signal outcome updates."""
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import database.repository as repository

IST = ZoneInfo("Asia/Kolkata")


class FakeSession:
    def __init__(self, rows):
        self.rows = rows
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    async def execute(self, _statement):
        return SimpleNamespace(all=lambda: self.rows)

    async def commit(self):
        self.commits += 1

    async def rollback(self):
        self.rollbacks += 1

    async def close(self):
        self.closed = True


def make_pair(symbol, signal_time, *, entry=None, opened_at=None):
    signal = SimpleNamespace(
        symbol=symbol,
        timestamp_utc=signal_time.astimezone(timezone.utc),
        signal_type="CALL",
        stop_loss=90.0,
        target_1=110.0,
        target_2=120.0,
    )
    outcome = SimpleNamespace(
        status="PENDING",
        entry_price=entry,
        opened_at=opened_at,
        mfe=0.0,
        mae=0.0,
        exit_reason=None,
        exit_price=None,
        r_multiple=None,
        closed_at=None,
    )
    return outcome, signal


def install_session(monkeypatch, session):
    async def fake_get_session():
        return session
    monkeypatch.setattr(repository, "get_session", fake_get_session)


def test_batch_uses_each_symbols_own_ohlc_and_counts_all_rows(monkeypatch):
    stamp = datetime(2026, 12, 23, 10, 0, tzinfo=IST)
    previous = stamp - timedelta(minutes=5)
    a = make_pair("AAA", previous)
    b = make_pair("BBB", previous)
    # Give BBB a price-level-specific stop/targets. Reusing AAA's absolute
    # levels would correctly classify BBB's 200 open as a gap through TP1.
    b[1].stop_loss = 190.0
    b[1].target_1 = 210.0
    b[1].target_2 = 220.0
    prior_day = make_pair("OLD", stamp - timedelta(days=1))
    session = FakeSession([a, b, prior_day])
    install_session(monkeypatch, session)

    candles = {
        "AAA": {"timestamp": stamp, "open": 100, "high": 105, "low": 98, "close": 103},
        "BBB": {"timestamp": stamp, "open": 200, "high": 203, "low": 197, "close": 201},
        "OLD": {"timestamp": stamp, "open": 300, "high": 305, "low": 298, "close": 302},
    }

    changed = asyncio.run(repository.update_signal_outcomes(candles))

    assert changed == 3
    assert (a[0].entry_price, a[0].mfe, a[0].mae) == (100.0, 5.0, 2.0)
    assert (b[0].entry_price, b[0].mfe, b[0].mae) == (200.0, 3.0, 3.0)
    assert prior_day[0].status == "EXPIRED"
    assert prior_day[0].exit_reason == "SESSION_END"
    assert session.commits == 1
    assert session.closed


def test_time_exit_uses_the_same_symbols_close(monkeypatch):
    stamp = datetime(2026, 12, 23, 10, 10, tzinfo=IST)
    opened = stamp - timedelta(minutes=2)
    pair = make_pair("AAA", stamp - timedelta(minutes=10), entry=100.0, opened_at=opened)
    session = FakeSession([pair])
    install_session(monkeypatch, session)
    monkeypatch.setattr(repository.settings, "max_holding_minutes", 1)

    candles = {
        "AAA": {"timestamp": stamp, "open": 101, "high": 103, "low": 99, "close": 102.5},
        "BBB": {"timestamp": stamp, "open": 500, "high": 510, "low": 490, "close": 505},
    }

    assert asyncio.run(repository.update_signal_outcomes(candles)) == 1
    assert pair[0].status == "WIN"
    assert pair[0].exit_reason == "TIME"
    assert pair[0].exit_price == 102.5
    assert pair[0].r_multiple == 0.25


def test_empty_pending_result_is_safe(monkeypatch):
    stamp = datetime(2026, 12, 23, 10, 15, tzinfo=IST)
    session = FakeSession([])
    install_session(monkeypatch, session)

    assert asyncio.run(repository.update_signal_outcomes({
        "AAA": {"timestamp": stamp, "open": 100, "high": 101, "low": 99, "close": 100}
    })) == 0
    assert session.commits == 0
    assert session.rollbacks == 0
    assert session.closed



def test_completed_outcome_requeues_exit_update_after_entry_was_sent(monkeypatch):
    stamp = datetime(2026, 12, 23, 10, 10, tzinfo=IST)
    opened = stamp - timedelta(minutes=2)
    pair = make_pair("AAA", stamp - timedelta(minutes=10), entry=100.0, opened_at=opened)
    pair[1].id = 123
    pair[1].atr = 0.0
    old_created = stamp - timedelta(hours=1)
    outbox = SimpleNamespace(
        signal_id=123, status="sent", message="ENTRY ALERT", attempts=3,
        last_error=None, sent_at=old_created, created_at=old_created,
    )

    class OutboxSession(FakeSession):
        async def scalar(self, _statement):
            return outbox

    session = OutboxSession([pair])
    install_session(monkeypatch, session)
    monkeypatch.setattr(repository.settings, "max_holding_minutes", 1)
    candles = {
        "AAA": {"timestamp": stamp, "open": 101, "high": 103, "low": 99, "close": 102.5},
    }

    assert asyncio.run(repository.update_signal_outcomes(candles)) == 1
    assert pair[0].exit_reason == "TIME"
    assert outbox.status == "queued"
    assert outbox.message.startswith("📤 TRADE EXIT | AAA | CALL")
    assert "ENTRY ALERT" not in outbox.message
    assert "\\nReason: TIME" in outbox.message
    assert "Realised result: +0.25R" in outbox.message
    assert outbox.attempts == 0 and outbox.sent_at is None
    assert outbox.created_at > old_created

"""Atomic claim/recovery tests for the durable Telegram outbox."""

import asyncio
from datetime import datetime, timedelta, timezone

from database import repository
from database.models import TelegramOutbox


class _Result:
    def __init__(self, rows=None):
        self.rows = rows or []

    def scalars(self):
        return self

    def all(self):
        return self.rows


class _Session:
    def __init__(self, rows=None, row=None):
        self.rows = rows or []
        self.row = row
        self.committed = False
        self.closed = False
        self.statement = None

    async def execute(self, statement):
        self.statement = statement
        return _Result(self.rows)

    async def get(self, model, row_id):
        return self.row if self.row and self.row.id == row_id else None

    async def commit(self):
        self.committed = True

    async def rollback(self):
        return None

    async def close(self):
        self.closed = True


def test_claim_pending_outbox_marks_rows_sending_and_commits(monkeypatch):
    queued = TelegramOutbox(id=7, signal_id=11, message="alert", status="queued", attempts=0)
    stale = TelegramOutbox(
        id=8, signal_id=12, message="retry", status="sending", attempts=1,
        claimed_at=datetime.now(timezone.utc) - timedelta(minutes=8),
    )
    session = _Session(rows=[queued, stale])
    monkeypatch.setattr(repository, "get_session", lambda: _async_value(session))

    claimed = asyncio.run(repository.claim_pending_telegram_outbox(limit=10))

    assert [item["id"] for item in claimed] == [7, 8]
    assert queued.status == stale.status == "sending"
    assert queued.claimed_at is not None and stale.claimed_at is not None
    assert session.committed and session.closed


def _async_value(value):
    async def _get():
        return value
    return _get()


def test_mark_outbox_sent_clears_claim(monkeypatch):
    row = TelegramOutbox(id=7, signal_id=11, message="alert", status="sending", attempts=0,
                         claimed_at=datetime.now(timezone.utc))
    session = _Session(row=row)
    monkeypatch.setattr(repository, "get_session", lambda: _async_value(session))

    result = asyncio.run(repository.mark_telegram_outbox_sent(7))

    assert result is True
    assert row.status == "sent" and row.sent_at is not None
    assert row.claimed_at is None and session.committed


def test_mark_outbox_failed_requeues_then_dead_letters(monkeypatch):
    row = TelegramOutbox(id=7, signal_id=11, message="alert", status="sending", attempts=3,
                         claimed_at=datetime.now(timezone.utc))
    session = _Session(row=row)
    monkeypatch.setattr(repository, "get_session", lambda: _async_value(session))

    assert asyncio.run(repository.mark_telegram_outbox_failed(7, "temporary")) is True
    assert row.status == "queued" and row.attempts == 4 and row.claimed_at is None

    row.status = "sending"
    row.claimed_at = datetime.now(timezone.utc)
    assert asyncio.run(repository.mark_telegram_outbox_failed(7, "permanent")) is True
    assert row.status == "dead" and row.attempts == 5

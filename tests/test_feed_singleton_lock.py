import asyncio

import database.repository as repository
import main


class FakeResult:
    def __init__(self, value):
        self.value = value

    def scalar(self):
        return self.value


class FakeConnection:
    def __init__(self, acquired=True):
        self.acquired = acquired
        self.statements = []
        self.commits = 0
        self.closed = False

    async def execute(self, statement, params=None):
        self.statements.append((str(statement), params or {}))
        return FakeResult(main.FEED_LEASE_OWNER_ID if self.acquired else None)

    async def commit(self):
        self.commits += 1

    async def close(self):
        self.closed = True


class FakeEngine:
    def __init__(self, connection):
        self.connection = connection

    async def connect(self):
        return self.connection


def test_feed_lock_acquire_and_release_uses_one_session_connection(monkeypatch):
    connection = FakeConnection(acquired=True)
    monkeypatch.setattr(repository, "get_db_engine", lambda: FakeEngine(connection))

    async def run():
        assert await main._acquire_feed_lock() is True
        assert main.app_state["feed_lock_owned"] is True
        assert main.app_state["feed_lock_connection"] is connection
        await main._release_feed_lock()

    asyncio.run(run())
    assert connection.commits == 2
    assert connection.closed is True
    assert "CREATE TABLE IF NOT EXISTS bot_feed_leases" in connection.statements[0][0]
    assert "INSERT INTO bot_feed_leases" in connection.statements[1][0]
    assert "DELETE FROM bot_feed_leases" in connection.statements[2][0]
    assert main.app_state["feed_lock_owned"] is False
    assert main.app_state["feed_lock_connection"] is None


def test_second_instance_does_not_start_feed_when_lock_is_owned(monkeypatch):
    connection = FakeConnection(acquired=False)
    monkeypatch.setattr(repository, "get_db_engine", lambda: FakeEngine(connection))

    async def run():
        assert await main._acquire_feed_lock() is False

    asyncio.run(run())
    assert connection.closed is True
    assert main.app_state["feed_lock_owned"] is False
    assert main.app_state["feed_lock_connection"] is None

import asyncio
import threading

from market_data.angelone_adapter import AngelOneAdapter


def test_tick_handoff_reserves_capacity_before_enqueue_and_releases_on_full_queue():
    adapter = AngelOneAdapter(["RELIANCE"], lambda _: None)
    adapter._tick_queue = asyncio.Queue(maxsize=1)
    adapter._tick_slots = threading.BoundedSemaphore(1)

    # Simulate the slot reserved by the WebSocket thread.
    assert adapter._tick_slots.acquire(blocking=False)
    adapter._tick_queue.put_nowait("already queued")

    # A defensive queue-full path must not leak the reserved slot.
    adapter._enqueue_tick("overflow")
    assert adapter.dropped_ticks == 1
    assert adapter._tick_slots.acquire(blocking=False)


def test_tick_handoff_releases_reserved_slot_if_queue_is_closed():
    adapter = AngelOneAdapter(["RELIANCE"], lambda _: None)
    adapter._tick_queue = None
    adapter._tick_slots = threading.BoundedSemaphore(1)

    assert adapter._tick_slots.acquire(blocking=False)
    adapter._enqueue_tick("late callback")

    # A callback already scheduled during shutdown must release its reservation.
    assert adapter._tick_slots.acquire(blocking=False)


def test_tick_worker_releases_slot_after_processing():
    async def run():
        processed = []

        async def callback(message):
            processed.append(message)

        adapter = AngelOneAdapter(["RELIANCE"], callback)
        adapter._stop_event = threading.Event()
        adapter._tick_queue = asyncio.Queue(maxsize=1)
        adapter._tick_slots = threading.BoundedSemaphore(1)
        assert adapter._tick_slots.acquire(blocking=False)
        await adapter._tick_queue.put("tick")

        worker = asyncio.create_task(adapter._tick_worker())
        adapter._tick_worker_task = worker
        await asyncio.wait_for(adapter._tick_queue.join(), timeout=1)
        adapter._stop_event.set()
        worker.cancel()
        try:
            await worker
        except asyncio.CancelledError:
            pass

        assert processed == ["tick"]
        assert adapter._tick_slots.acquire(blocking=False)

    asyncio.run(run())


def test_tick_worker_records_queue_latency_and_processing_timestamp():
    async def run():
        processed = []

        async def callback(message):
            processed.append(message)

        adapter = AngelOneAdapter(["RELIANCE"], callback)
        adapter._stop_event = threading.Event()
        adapter._tick_queue = asyncio.Queue(maxsize=2)
        adapter._tick_slots = threading.BoundedSemaphore(2)
        assert adapter._tick_slots.acquire(blocking=False)
        adapter._enqueue_tick("tick-1")
        worker = asyncio.create_task(adapter._tick_worker())
        adapter._tick_worker_task = worker
        await asyncio.wait_for(adapter._tick_queue.join(), timeout=1)
        adapter._stop_event.set()
        worker.cancel()
        try:
            await worker
        except asyncio.CancelledError:
            pass

        snapshot = adapter.health_snapshot()
        assert processed == ["tick-1"]
        assert adapter.last_tick_processed_at is not None
        assert adapter.last_tick_queue_delay_seconds is not None
        assert snapshot["tick_queue_capacity"] == 5000
        assert snapshot["tick_queue_high_watermark"] == 1
        assert snapshot["tick_worker_running"] is False
        assert snapshot["tick_worker_error_count"] == 0

    asyncio.run(run())


def test_tick_worker_counts_callback_errors_and_continues_processing():
    async def run():
        processed = []

        def callback(message):
            if message == "bad":
                raise RuntimeError("test callback failure")
            processed.append(message)

        adapter = AngelOneAdapter(["RELIANCE"], callback)
        adapter._stop_event = threading.Event()
        adapter._tick_queue = asyncio.Queue(maxsize=2)
        adapter._tick_slots = threading.BoundedSemaphore(2)
        for item in ("bad", "good"):
            assert adapter._tick_slots.acquire(blocking=False)
            adapter._enqueue_tick(item)

        worker = asyncio.create_task(adapter._tick_worker())
        await asyncio.wait_for(adapter._tick_queue.join(), timeout=1)
        adapter._stop_event.set()
        worker.cancel()
        try:
            await worker
        except asyncio.CancelledError:
            pass

        assert processed == ["good"]
        assert adapter.tick_worker_error_count == 1
        assert adapter._tick_slots.acquire(blocking=False)
        assert adapter._tick_slots.acquire(blocking=False)

    asyncio.run(run())

def test_candle_builder_resets_active_bar_and_vwap_after_feed_gap():
    from candles.candle_builder import CandleBuilder
    from datetime import datetime
    from zoneinfo import ZoneInfo

    builder = CandleBuilder("5min")
    builder.process_tick("RELIANCE", "NSE", 100.0, 10,
                         datetime(2026, 12, 16, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")))
    key = "RELIANCE|NSE"
    assert key in builder._active
    assert key in builder._vwap

    builder.reset_live_state(["RELIANCE"], "NSE")

    assert key not in builder._active
    assert key not in builder._vwap


def test_overflow_resync_waits_for_reserved_loop_callbacks_before_queue_drain():
    async def run():
        adapter = AngelOneAdapter(["RELIANCE"], lambda _: None)
        adapter._tick_queue = asyncio.Queue(maxsize=1)
        adapter._tick_slots = threading.BoundedSemaphore(1)
        adapter._stop_event = threading.Event()

        processed = []

        async def callback(message):
            processed.append(message)

        adapter.on_tick_callback = callback
        worker = asyncio.create_task(adapter._tick_worker())

        # Simulate an SDK callback that reserved capacity but has not yet
        # executed its call_soon_threadsafe callback on the asyncio loop.
        assert adapter._reserve_tick_slot()
        assert adapter._pending_tick_handoffs == 1

        drain = asyncio.create_task(adapter._wait_for_tick_handoffs(timeout=1))
        await asyncio.sleep(0.02)
        assert not drain.done()

        # The scheduled callback now reaches the loop and enqueues the tick.
        adapter._enqueue_tick("reserved tick")
        await drain

        adapter._stop_event.set()
        worker.cancel()
        try:
            await worker
        except asyncio.CancelledError:
            pass

        assert processed == ["reserved tick"]
        assert adapter._pending_tick_handoffs == 0

    asyncio.run(run())


def test_first_partial_candle_after_feed_resync_is_not_emitted():
    from candles.candle_builder import CandleBuilder
    from datetime import datetime
    from zoneinfo import ZoneInfo

    tz = ZoneInfo("Asia/Kolkata")
    builder = CandleBuilder("5min")
    builder.process_tick("RELIANCE", "NSE", 100.0, 10, datetime(2026, 12, 16, 10, 0, tzinfo=tz))
    builder.reset_live_state(["RELIANCE"], "NSE")

    # Feed resumes mid-interval. The 10:00–10:05 fragment is not a full candle.
    assert builder.process_tick(
        "RELIANCE", "NSE", 101.0, 2, datetime(2026, 12, 16, 10, 2, tzinfo=tz)
    ) is None
    assert builder.process_tick(
        "RELIANCE", "NSE", 102.0, 3, datetime(2026, 12, 16, 10, 5, tzinfo=tz)
    ) is None

    # The next full 5-minute interval is eligible for normal evaluation.
    assert builder.process_tick(
        "RELIANCE", "NSE", 103.0, 4, datetime(2026, 12, 16, 10, 6, tzinfo=tz)
    ) is None
    completed = builder.process_tick(
        "RELIANCE", "NSE", 104.0, 5, datetime(2026, 12, 16, 10, 10, tzinfo=tz)
    )
    assert completed is not None
    assert completed["timestamp"] == datetime(2026, 12, 16, 10, 5, tzinfo=tz)


def test_history_warmup_accepts_complete_cached_history_without_rest_retry(monkeypatch):
    monkeypatch.setattr(AngelOneAdapter, "_is_history_window_open", staticmethod(lambda now=None: True))
    from candles import candle_builder
    import market_data.angelone_adapter as adapter_module
    import database.repository as repository

    # Freeze the clock after the close so this test is independent of CI time.
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    fixed_now = datetime(2026, 12, 21, 18, 0, tzinfo=ZoneInfo("Asia/Kolkata"))

    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed_now if tz is not None else fixed_now.replace(tzinfo=None)

    monkeypatch.setattr(adapter_module, "datetime", FrozenDateTime)

    # Five complete weekdays × 28 five-minute candles = 140 validated bars.
    # The cache has enough depth and session diversity to satisfy warm-up.
    cached_rows = []
    for day_offset in range(7, 2, -1):
        day = fixed_now.date() - timedelta(days=day_offset)
        if day.weekday() >= 5:
            continue
        for index in range(28):
            stamp = datetime.combine(
                day, datetime.min.time(), tzinfo=ZoneInfo("Asia/Kolkata")
            ) + timedelta(hours=9, minutes=15 + 5 * index)
            cached_rows.append([stamp.isoformat(), 100, 102, 99, 101, 1000])

    async def load_cache(symbols, since):
        assert symbols == ["RELIANCE"]
        return {"RELIANCE": cached_rows}

    monkeypatch.setattr(repository, "load_market_candle_history", load_cache)
    builder = candle_builder.CandleBuilder("5min")
    monkeypatch.setattr(candle_builder, "get_candle_builder", lambda timeframe: builder)

    class API:
        calls = 0

        def getCandleData(self, params):
            self.calls += 1
            return {"status": True, "data": []}

    api = API()
    adapter = AngelOneAdapter(["RELIANCE"], lambda _: None)
    adapter._token_to_symbol = {"token-1": "RELIANCE"}

    asyncio.run(adapter._warmup_history(api))

    assert adapter.history_seeded_symbols == {"RELIANCE"}
    assert adapter.history_warmup_complete is True
    assert adapter.history_metrics["cache_seeded_symbols"] == 1
    assert adapter.history_metrics["failed_symbols"] == []
    assert api.calls == 0

def test_history_warmup_stays_blocked_when_api_rejects_history(monkeypatch):
    monkeypatch.setattr(AngelOneAdapter, "_is_history_window_open", staticmethod(lambda now=None: True))
    from candles import candle_builder

    class Builder:
        _history = {}

        def seed_history(self, symbol, exchange, rows):
            return 0

    class API:
        def getCandleData(self, params):
            return {"status": False, "errorcode": "AB1004", "message": "Invalid request"}

    monkeypatch.setattr(candle_builder, "get_candle_builder", lambda timeframe: Builder())
    adapter = AngelOneAdapter(["RELIANCE"], lambda _: None)
    adapter._token_to_symbol = {"token-1": "RELIANCE"}

    async def stop_after_first_retry_wait(seconds):
        # This test verifies the blocked state, not the production retry loop.
        adapter._stop_event.set()

    monkeypatch.setattr("market_data.angelone_adapter.asyncio.sleep", stop_after_first_retry_wait)
    asyncio.run(adapter._warmup_history(API()))

    assert adapter.history_warmup_complete is False
    assert adapter.history_seeded_symbols == set()
    assert adapter.history_metrics["failed_symbols"] == ["RELIANCE"]


def test_history_rate_limit_classifier_distinguishes_throttle_from_permanent_error():
    assert AngelOneAdapter._history_error_kind(
        RuntimeError("Access denied because of exceeding access rate")
    ) == "rate_limit"
    assert AngelOneAdapter._history_error_kind(TimeoutError("request timeout")) == "transient"
    assert AngelOneAdapter._history_error_kind(RuntimeError("invalid token")) == "permanent"


def test_history_reseed_rebuilds_today_vwap_when_rest_rows_are_duplicates(monkeypatch):
    monkeypatch.setattr(AngelOneAdapter, "_is_history_window_open", staticmethod(lambda now=None: True))
    from datetime import datetime as RealDateTime
    from zoneinfo import ZoneInfo
    from candles import candle_builder

    fixed_now = RealDateTime(2026, 12, 17, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))

    class FrozenDateTime(RealDateTime):
        @classmethod
        def now(cls, tz=None):
            return fixed_now if tz is not None else fixed_now.replace(tzinfo=None)

    monkeypatch.setattr(candle_builder, "datetime", FrozenDateTime)
    builder = candle_builder.CandleBuilder("5min")
    rows = [
        ["2026-12-17T09:15:00+05:30", 100, 102, 99, 101, 1000],
        ["2026-12-17T09:20:00+05:30", 101, 103, 100, 102, 2000],
    ]

    assert builder.seed_history("RELIANCE", "NSE", rows) == 2
    key = "RELIANCE|NSE"
    expected_volume = 3000.0
    expected_pv = ((102 + 99 + 101) / 3) * 1000 + ((103 + 100 + 102) / 3) * 2000
    assert builder._vwap[key]["volume"] == expected_volume

    builder.reset_live_state(["RELIANCE"], "NSE")
    assert key not in builder._vwap

    # A duplicate-only REST response must still restore today's session VWAP.
    assert builder.seed_history("RELIANCE", "NSE", rows) == 0
    assert builder._vwap[key]["volume"] == expected_volume
    assert builder._vwap[key]["pv"] == expected_pv


def test_history_rate_limit_stops_the_entire_premarket_pass_without_retry(monkeypatch):
    monkeypatch.setattr(AngelOneAdapter, "_is_history_window_open", staticmethod(lambda now=None: True))
    from candles import candle_builder

    class Builder:
        _history = {}

        def seed_history(self, symbol, exchange, rows):
            return 0

    class API:
        calls = 0

        def getCandleData(self, params):
            self.calls += 1
            return {
                "status": False,
                "errorcode": "403",
                "message": "Access denied because of exceeding access rate",
            }

    monkeypatch.setattr(candle_builder, "get_candle_builder", lambda timeframe: Builder())
    import database.repository as repository
    async def empty_history_cache(symbols, since):
        return {}
    monkeypatch.setattr(repository, "load_market_candle_history", empty_history_cache)
    adapter = AngelOneAdapter(["RELIANCE", "TCS"], lambda _: None)
    adapter._token_to_symbol = {"token-1": "RELIANCE", "token-2": "TCS"}
    api = API()

    complete = asyncio.run(adapter._warmup_history_pass(api))

    assert complete is False
    assert api.calls == 1
    assert adapter.history_metrics["requests_total"] == 1
    assert adapter.history_metrics["retry_count"] == 0
    assert adapter.history_metrics["status"] == "rate_limited"
    assert adapter.history_metrics["pending_symbols"] == 2


def test_history_requests_are_available_outside_premarket_window():
    from datetime import datetime
    from zoneinfo import ZoneInfo

    tz = ZoneInfo("Asia/Kolkata")
    assert AngelOneAdapter._is_history_window_open(datetime(2026, 12, 17, 8, 30, tzinfo=tz))
    assert AngelOneAdapter._is_history_window_open(datetime(2026, 12, 17, 9, 15, tzinfo=tz))
    assert AngelOneAdapter._is_history_window_open(datetime(2026, 12, 19, 8, 30, tzinfo=tz))


def test_history_scheduler_starts_warmup_after_premarket_window(monkeypatch):
    adapter = AngelOneAdapter(["RELIANCE"], lambda _: None)
    adapter._token_to_symbol = {"token-1": "RELIANCE"}
    calls = []

    class API:
        pass

    async def warmup_pass(api):
        calls.append(api)
        adapter.history_warmup_complete = True
        return True

    # Even when the legacy window predicate says "closed", the scheduler
    # must attempt warm-up immediately; the pass itself handles pacing/retries.
    monkeypatch.setattr(AngelOneAdapter, "_is_history_window_open", staticmethod(lambda now=None: False))
    monkeypatch.setattr(adapter, "_warmup_history_pass", warmup_pass)

    asyncio.run(adapter._warmup_history(API()))

    assert len(calls) == 1
    assert adapter.history_warmup_complete is True


def test_cold_start_mid_interval_discards_first_partial_candle():
    from candles.candle_builder import CandleBuilder
    from datetime import datetime
    from zoneinfo import ZoneInfo

    tz = ZoneInfo("Asia/Kolkata")
    builder = CandleBuilder("5min")
    # Startup occurs at 10:02; the 10:00–10:05 bar is incomplete.
    builder.reset_live_state(["RELIANCE"], "NSE")
    assert builder.process_tick("RELIANCE", "NSE", 100.0, 10,
                                datetime(2026, 12, 16, 10, 2, tzinfo=tz)) is None
    assert builder.process_tick("RELIANCE", "NSE", 102.0, 5,
                                datetime(2026, 12, 16, 10, 5, tzinfo=tz)) is None
    assert builder.process_tick("RELIANCE", "NSE", 103.0, 4,
                                datetime(2026, 12, 16, 10, 6, tzinfo=tz)) is None
    completed = builder.process_tick("RELIANCE", "NSE", 104.0, 5,
                                     datetime(2026, 12, 16, 10, 10, tzinfo=tz))
    assert completed is not None
    assert completed["timestamp"] == datetime(2026, 12, 16, 10, 5, tzinfo=tz)


def test_history_cache_allows_intraday_gaps_and_accepts_fresh_tail():
    from datetime import datetime
    from zoneinfo import ZoneInfo

    tz = ZoneInfo("Asia/Kolkata")
    now = datetime(2026, 12, 21, 10, 55, tzinfo=tz)
    gapped = [
        ["2026-12-21T10:10:00+05:30", 100, 102, 99, 101, 1000],
        ["2026-12-21T10:45:00+05:30", 101, 103, 100, 102, 1200],
        ["2026-12-21T10:50:00+05:30", 102, 104, 101, 103, 900],
    ]
    contiguous = [
        ["2026-12-21T10:45:00+05:30", 101, 103, 100, 102, 1200],
        ["2026-12-21T10:50:00+05:30", 102, 104, 101, 103, 900],
    ]
    assert AngelOneAdapter._history_rows_contiguous(gapped, "5min", now=now) is True
    assert AngelOneAdapter._history_rows_contiguous(contiguous, "5min", now=now) is True


def test_live_vwap_uses_same_typical_price_method_as_historical_seed():
    from candles.candle_builder import CandleBuilder
    from datetime import datetime
    from zoneinfo import ZoneInfo

    tz = ZoneInfo("Asia/Kolkata")
    builder = CandleBuilder("5min")
    builder.process_tick("RELIANCE", "NSE", 100.0, 10,
                         datetime(2026, 12, 16, 10, 0, tzinfo=tz))
    builder.process_tick("RELIANCE", "NSE", 110.0, 10,
                         datetime(2026, 12, 16, 10, 2, tzinfo=tz))
    completed = builder.process_tick("RELIANCE", "NSE", 105.0, 0,
                                     datetime(2026, 12, 16, 10, 5, tzinfo=tz))
    expected = (110.0 + 100.0 + 110.0) / 3.0
    assert completed is not None
    assert abs(completed["vwap"] - expected) < 1e-9


def test_history_cache_without_current_session_bars_is_rejected_during_market():
    from datetime import datetime
    from zoneinfo import ZoneInfo

    tz = ZoneInfo("Asia/Kolkata")
    now = datetime(2026, 12, 21, 10, 55, tzinfo=tz)
    prior_session_only = [
        ["2026-12-18T15:20:00+05:30", 100, 102, 99, 101, 1000],
        ["2026-12-18T15:25:00+05:30", 101, 103, 100, 102, 1200],
    ]
    assert AngelOneAdapter._history_rows_contiguous(
        prior_session_only, "5min", now=now
    ) is False


def test_history_continuity_allows_overnight_gap():
    from datetime import datetime
    from zoneinfo import ZoneInfo

    tz = ZoneInfo("Asia/Kolkata")
    now = datetime(2026, 12, 21, 9, 25, tzinfo=tz)
    overnight = [
        ["2026-12-18T15:20:00+05:30", 100, 102, 99, 101, 1000],
        ["2026-12-18T15:25:00+05:30", 101, 103, 100, 102, 1200],
        ["2026-12-21T09:15:00+05:30", 102, 104, 101, 103, 900],
        ["2026-12-21T09:20:00+05:30", 103, 105, 102, 104, 800],
    ]
    assert AngelOneAdapter._history_rows_contiguous(
        overnight, "5min", now=now
    ) is True


def test_history_validation_rejects_duplicate_malformed_and_out_of_session_rows():
    from datetime import datetime
    from zoneinfo import ZoneInfo

    tz = ZoneInfo("Asia/Kolkata")
    now = datetime(2026, 12, 21, 11, 0, tzinfo=tz)
    rows = [
        ["2026-12-21T09:15:00+05:30", 100, 102, 99, 101, 1000],
        ["2026-12-21T09:15:00+05:30", 100, 102, 99, 101, 1000],  # duplicate bucket
        ["2026-12-21T10:55:00+05:30", 101, 103, 100, 102, 900],
        ["2026-12-21T09:20:00+05:30", 100, float("nan"), 99, 101, 1000],
        ["2026-12-21T08:55:00+05:30", 100, 102, 99, 101, 1000],  # pre-market
        ["2026-12-21T11:00:00+05:30", 100, 102, 99, 101, 1000],  # forming/current
        ["2026-12-19T09:15:00+05:30", 100, 102, 99, 101, 1000],  # weekend
    ]
    assert AngelOneAdapter._count_valid_history_rows(rows, "5min", now=now) == 2
    assert AngelOneAdapter._history_rows_contiguous(rows, "5min", now=now) is True


def test_history_cache_restore_isolates_a_single_symbol_seed_exception(monkeypatch):
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    from candles import candle_builder
    import database.repository as repository

    tz = ZoneInfo("Asia/Kolkata")
    now = datetime(2026, 12, 21, 18, 0, tzinfo=tz)
    # Five complete trading sessions satisfy production cache-validation gates.
    session_days = [
        datetime(2026, 12, 14, tzinfo=tz),
        datetime(2026, 12, 15, tzinfo=tz),
        datetime(2026, 12, 16, tzinfo=tz),
        datetime(2026, 12, 17, tzinfo=tz),
        datetime(2026, 12, 18, tzinfo=tz),
    ]
    rows = []
    for day in session_days:
        for index in range(28):
            stamp = day.replace(hour=9, minute=15) + timedelta(minutes=5 * index)
            price = 100.0 + len(rows)
            rows.append([stamp.isoformat(), price, price + 1, price - 1, price + 0.5, 1000])

    class Builder:
        def __init__(self):
            self._history = {}

        def seed_history(self, symbol, exchange, values):
            if symbol == "BROKEN":
                raise ValueError("corrupt cache row")
            self._history[f"{symbol}|{exchange}"] = list(values)

    builder = Builder()
    monkeypatch.setattr(candle_builder, "get_candle_builder", lambda timeframe: builder)

    async def load_history(symbols, since):
        return {"BROKEN": rows, "RELIANCE": rows}

    monkeypatch.setattr(repository, "load_market_candle_history", load_history)

    adapter = AngelOneAdapter(["BROKEN", "RELIANCE"], lambda _: None)
    restored = asyncio.run(adapter._restore_history_cache(builder, now=now))
    assert restored == 1
    assert adapter.history_seeded_symbols == {"RELIANCE"}
    assert adapter.history_metrics["cache_failed_symbols"] == ["BROKEN"]

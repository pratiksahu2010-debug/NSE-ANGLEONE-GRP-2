"""Angel One WebSocket reliability: close details, heartbeat, reconnect, resubscribe, health.

All tests use in-process fakes for the SmartAPI SDK and websocket-client; nothing
touches the network, Render or Neon, and no orders are ever placed.
"""
import asyncio
import json
import logging
import random
import sys
import threading
import time
import types
from contextlib import contextmanager
from datetime import datetime, timedelta
from unittest import mock
from zoneinfo import ZoneInfo

import websocket

from market_data.angelone_adapter import AngelOneAdapter
from market_data.feed_health import evaluate_feed_health

IST = ZoneInfo("Asia/Kolkata")
TEXT = websocket.ABNF.OPCODE_TEXT
BINARY = websocket.ABNF.OPCODE_BINARY
SYMBOL_COUNT = 75


def make_adapter(monitor_tick=5.0):
    symbols = [f"SYM{i:02d}" for i in range(SYMBOL_COUNT)]
    adapter = AngelOneAdapter(symbols, lambda message: None)
    adapter._token_to_symbol = {str(1000 + i): name for i, name in enumerate(symbols)}
    adapter._monitor_tick = monitor_tick  # large => heartbeat thread stays idle unless a test wants it
    return adapter


class Env:
    """Fake SmartAPI SDK + websocket-client sockets driven by a per-test script."""

    def __init__(self, script=None, close_code=None, close_msg=None, fail_subscribe=False):
        self.script = script or (lambda app: None)
        self.close_code, self.close_msg = close_code, close_msg
        self.fail_subscribe = fail_subscribe
        self.apps, self.sdks = [], []

    @contextmanager
    def installed(self):
        env = self

        class FakeSDK:
            ROOT_URI = "wss://fake.invalid/stream"
            QUOTE, NSE_CM, NSE_FO = 2, 1, 2

            def __init__(self, auth, api_key, client_code, feed_token, max_retry_attempt=0):
                self.subscriptions, self.wsapp = [], None
                env.sdks.append(self)

            def subscribe(self, correlation_id, mode, token_list):
                if env.fail_subscribe:
                    raise RuntimeError("subscribe rejected")
                self.subscriptions.append((correlation_id, mode, token_list))

            def _on_open(self, wsapp):
                self.on_open(wsapp)

            def _on_close(self, wsapp):
                self.on_close(wsapp)

            def _on_error(self, wsapp, error):
                self.on_error(wsapp, error)

            def _on_ping(self, *args):
                pass

            def _on_pong(self, *args):
                pass

            def _on_data(self, wsapp, data, data_type, continue_flag):
                self.on_data(wsapp, data)  # the real SDK decodes binary; the fake passes dicts

        class FakeSock:
            connected = False

        class FakeApp:
            def __init__(self, url, header=None, on_open=None, on_error=None, on_close=None,
                         on_data=None, on_ping=None, on_pong=None):
                self.cb = {"on_open": on_open, "on_error": on_error, "on_close": on_close, "on_data": on_data}
                self.sock, self.sent = FakeSock(), []
                self.closed = threading.Event()
                self.run_kwargs = None
                env.apps.append(self)

            def send(self, text):
                if not self.sock.connected:
                    raise ConnectionError("socket closed")
                self.sent.append(text)

            def close(self):
                self.sock.connected = False
                self.closed.set()

            def run_forever(self, **kwargs):
                self.run_kwargs = kwargs
                self.sock.connected = True
                self.cb["on_open"](self)
                env.script(self)
                self.sock.connected = False
                self.cb["on_close"](self, env.close_code, env.close_msg)

        sdk_module = types.ModuleType("SmartApi.smartWebSocketV2")
        sdk_module.SmartWebSocketV2 = FakeSDK
        package = types.ModuleType("SmartApi")
        package.smartWebSocketV2 = sdk_module
        with mock.patch.dict(sys.modules, {"SmartApi": package, "SmartApi.smartWebSocketV2": sdk_module}), \
                mock.patch.object(websocket, "WebSocketApp", FakeApp):
            yield self


def feed_pong(app):
    app.cb["on_data"](app, "pong", TEXT, True)


def feed_tick(app, token="1000", price_paise=250050):
    app.cb["on_data"](app, {"token": token, "last_traded_price": price_paise}, BINARY, True)


# ---------------------------------------------------------------- close / error details
def test_unexpected_disconnect_records_close_code_and_reason():
    adapter = make_adapter()
    env = Env(script=feed_pong, close_code=1006, close_msg="abnormal closure")
    with env.installed():
        adapter._connect_once("Bearer a", "feed")
    assert adapter.last_close_code == 1006
    assert adapter.last_close_message == "abnormal closure"
    assert "1006" in adapter.last_disconnect_reason and "abnormal closure" in adapter.last_disconnect_reason
    assert adapter.is_connected is False and adapter.connection_status == "disconnected"
    snapshot = adapter.health_snapshot()
    assert snapshot["last_close_code"] == 1006 and snapshot["healthy"] is False


def test_close_without_frame_is_reported_distinctly():
    adapter = make_adapter()
    with Env(script=feed_pong).installed():
        adapter._connect_once("Bearer a", "feed")
    assert adapter.last_disconnect_reason == "connection_lost_without_close_frame"
    assert adapter.last_close_code is None


def test_connection_error_keeps_full_details():
    adapter = make_adapter()

    def script(app):
        app.cb["on_error"](app, ConnectionResetError(104, "Connection reset by peer"))

    with Env(script=script).installed():
        adapter._connect_once("Bearer a", "feed")
    error = adapter.last_error
    assert error["type"] == "ConnectionResetError" and error["errno"] == 104
    assert "Connection reset by peer" in error["message"]
    assert "104" in " ".join(error["args"]) and error["context"] == "websocket"


def test_non_exception_error_objects_are_kept():
    adapter = make_adapter()
    adapter._record_error("Max retry attempt reached", context="websocket")
    assert adapter.last_error["message"] == "Max retry attempt reached"
    assert adapter.last_error["type"] == "str"


# ---------------------------------------------------------------- heartbeat
def test_text_ping_is_sent_periodically_and_pong_is_tracked():
    adapter = make_adapter(monitor_tick=0.01)
    adapter._heartbeat_interval = 0.05
    adapter._pong_timeout = 5.0
    apps = []

    def script(app):
        apps.append(app)
        deadline = time.monotonic() + 0.4
        answered = 0
        while time.monotonic() < deadline:
            if len(app.sent) > answered:
                answered = len(app.sent)
                feed_pong(app)
            time.sleep(0.01)

    with Env(script=script).installed():
        adapter._connect_once("Bearer a", "feed")
    assert set(apps[0].sent) == {"ping"} and len(apps[0].sent) >= 3
    assert adapter.last_ping_sent_at is not None
    assert adapter.last_text_pong_at is not None


def test_heartbeat_timeout_triggers_controlled_reconnect():
    adapter = make_adapter(monitor_tick=0.02)
    adapter._heartbeat_interval = 0.05
    adapter._pong_timeout = 0.15  # the fake server never answers the ping

    def script(app):
        assert app.closed.wait(5), "adapter never closed the stale socket"

    env = Env(script=script)
    started = time.monotonic()
    with env.installed():
        adapter._connect_once("Bearer a", "feed")
    assert time.monotonic() - started < 4
    assert adapter.last_disconnect_reason == "heartbeat_timeout"
    assert env.apps[0].sent[0] == "ping"
    assert adapter.is_connected is False and adapter.is_healthy is False


def test_stale_pong_detection_and_recovery_logic():
    adapter = make_adapter()
    adapter.is_connected = True
    adapter.subscription_confirmed = True
    adapter.expected_symbol_count = adapter.subscribed_symbol_count = SYMBOL_COUNT
    now = time.monotonic()
    adapter._open_mono = adapter._subscribed_mono = now - 100
    adapter._ping_mono, adapter._unanswered_since = now - 25, now - 25  # ping unanswered > 20s
    assert adapter._heartbeat_stale_reason(now) == "heartbeat_timeout"
    adapter._unanswered_since = None  # a pong clears the condition
    assert adapter._heartbeat_stale_reason(now) is None
    adapter._ping_mono = now - 70  # heartbeat monitor itself stopped pinging
    assert adapter._heartbeat_stale_reason(now) == "heartbeat_monitor_stalled"


def test_failed_ping_send_requests_reconnect():
    adapter = make_adapter(monitor_tick=0.01)
    adapter._heartbeat_interval = 0.01

    def script(app):
        app.sock.connected = True
        app.send = mock.Mock(side_effect=BrokenPipeError("pipe"))  # ping fails
        assert app.closed.wait(5)

    with Env(script=script).installed():
        adapter._connect_once("Bearer a", "feed")
    assert adapter.last_disconnect_reason == "heartbeat_send_failed"
    assert adapter.last_error["type"] == "BrokenPipeError"


def test_transport_disconnect_is_promoted_to_controlled_reconnect():
    adapter = make_adapter(monitor_tick=0.01)

    def script(app):
        # Simulate a transport disappearing without a close callback.
        app.sock.connected = False
        assert app.closed.wait(2), "heartbeat monitor did not close the lost transport"

    with Env(script=script).installed():
        adapter._connect_once("Bearer a", "feed")

    assert adapter.last_disconnect_reason == "transport_disconnected"
    assert adapter.is_connected is False
    assert adapter.is_healthy is False


# ---------------------------------------------------------------- subscriptions
def test_resubscribes_all_75_symbols_in_two_batches_on_every_connection():
    adapter = make_adapter()
    expected = list(adapter._token_to_symbol.keys())
    seen = []

    def script(app):
        feed_pong(app)
        seen.append((adapter.subscribed_symbol_count, adapter.subscription_confirmed))

    env = Env(script=script)
    with env.installed():
        adapter._connect_once("Bearer a", "feed")  # initial connection
        adapter._connect_once("Bearer b", "feed")  # reconnection
    assert len(env.sdks) == 2
    for sdk in env.sdks:
        assert [sub[0] for sub in sdk.subscriptions] == ["nmx000000", "nmx000050"]
        assert [len(sub[2][0]["tokens"]) for sub in sdk.subscriptions] == [50, 25]
        flat = [t for sub in sdk.subscriptions for t in sub[2][0]["tokens"]]
        assert flat == expected and len(set(flat)) == SYMBOL_COUNT  # all 75, no duplicates
    assert seen == [(SYMBOL_COUNT, True), (SYMBOL_COUNT, True)]


def test_duplicate_open_callback_does_not_resubscribe():
    adapter = make_adapter()

    def script(app):
        app.cb["on_open"](app)  # a second on_open for the same socket
        feed_pong(app)

    env = Env(script=script)
    with env.installed():
        adapter._connect_once("Bearer a", "feed")
    assert len(env.sdks[0].subscriptions) == 2


def test_not_healthy_until_subscription_is_confirmed():
    adapter = make_adapter()
    states = []

    def script(app):
        states.append((adapter.is_connected, adapter.is_healthy, adapter.subscription_confirmed))
        feed_pong(app)
        states.append((adapter.is_connected, adapter.is_healthy, adapter.subscription_confirmed))

    with Env(script=script).installed():
        adapter._connect_once("Bearer a", "feed")
    assert states == [(True, False, False), (True, True, True)]
    assert adapter.subscription_confirmed_via is None or adapter.subscription_confirmed_via == "pong"


def test_first_tick_also_confirms_subscription_and_sets_last_tick():
    adapter = make_adapter()
    captured = {}

    def script(app):
        feed_tick(app)
        captured["via"] = adapter.subscription_confirmed_via
        captured["healthy"] = adapter.is_healthy
        captured["tick"] = adapter.last_tick_received_at

    with Env(script=script).installed():
        adapter._connect_once("Bearer a", "feed")
    assert captured["via"] == "tick" and captured["healthy"] is True and captured["tick"] is not None


def test_subscription_failure_closes_socket_and_never_reports_healthy():
    adapter = make_adapter()

    def script(app):
        assert app.closed.wait(5)

    with Env(script=script, fail_subscribe=True).installed():
        adapter._connect_once("Bearer a", "feed")
    assert adapter.last_disconnect_reason.startswith("subscription_failed")
    assert adapter.last_error["type"] == "RuntimeError"
    assert adapter.is_healthy is False


def test_server_error_frame_before_confirmation_requests_reconnect():
    adapter = make_adapter()

    def script(app):
        app.cb["on_data"](app, json.dumps({"errorCode": "1008", "errorMessage": "Invalid Token"}), TEXT, True)
        assert app.closed.wait(5)

    with Env(script=script).installed():
        adapter._connect_once("Bearer a", "feed")
    assert adapter.last_disconnect_reason == "subscription_error_frame"
    assert "Invalid Token" in adapter.last_error["message"]


def test_unconfirmed_subscription_times_out_and_reconnects():
    adapter = make_adapter(monitor_tick=0.02)
    adapter._subscription_confirm_timeout = 0.1  # no pong/tick ever arrives
    adapter._heartbeat_interval = 60.0

    def script(app):
        assert app.closed.wait(5)

    with Env(script=script).installed():
        adapter._connect_once("Bearer a", "feed")
    assert adapter.last_disconnect_reason == "subscription_unconfirmed"


# ---------------------------------------------------------------- single connection
def test_second_simultaneous_connection_is_refused():
    adapter = make_adapter()
    env = Env()
    with env.installed():
        assert adapter._connect_lock.acquire(blocking=False)
        try:
            try:
                adapter._connect_once("Bearer a", "feed")
                raise AssertionError("second connection was allowed")
            except RuntimeError as exc:
                assert "already active" in str(exc)
        finally:
            adapter._connect_lock.release()
    assert env.apps == []


def test_start_twice_does_not_create_a_second_supervisor():
    async def run():
        adapter = make_adapter()
        adapter._runner_task = asyncio.ensure_future(asyncio.sleep(30))
        try:
            assert await adapter.start() is adapter
            assert adapter._runner_task is not None and not adapter._runner_task.done()
        finally:
            adapter._runner_task.cancel()

    asyncio.run(run())


# ---------------------------------------------------------------- supervisor: reconnect + refresh
def _supervised(adapter, connect, refresh):
    adapter._backoff_delay = lambda attempt: 0.01
    adapter._connect_once = connect
    adapter._refresh_session = refresh

    async def run():
        adapter._async_stop_event = asyncio.Event()
        await asyncio.wait_for(
            adapter._connection_supervisor("api0", "Bearer old", "refresh0", "feed0"), timeout=10)

    asyncio.run(run())


def test_transient_disconnect_reuses_existing_session_without_refresh():
    adapter = make_adapter()
    connects, refreshes = [], []

    def connect(auth, feed):
        adapter._connection_error = None
        connects.append((auth, feed))
        if len(connects) == 1:
            raise ConnectionResetError(104, "network down")
        if len(connects) == 2:
            adapter._record_disconnect("heartbeat_timeout")
            return
        adapter._stop_event.set()

    def refresh(api, refresh_token):
        refreshes.append(refresh_token)
        return api, "Bearer fresh", "refresh1", "feed1"

    _supervised(adapter, connect, refresh)
    assert connects == [("Bearer old", "feed0")] * 3
    assert refreshes == []
    assert adapter.reconnect_count == 2
    assert adapter.session_refresh_count == 0


def test_reconnect_backoff_resets_only_after_confirmed_stable_connection():
    adapter = make_adapter()
    delays = []
    connects = []

    def connect(auth, feed):
        connects.append((auth, feed))
        if len(connects) == 1:
            adapter._last_connection_confirmed = True
            adapter._last_connection_duration_seconds = 61.0
        elif len(connects) < 4:
            adapter._last_connection_confirmed = False
            adapter._last_connection_duration_seconds = 2.0
        else:
            adapter._stop_event.set()

    adapter._connect_once = connect
    adapter._backoff_delay = lambda attempt: (delays.append(attempt) or 0.001)

    async def run():
        adapter._async_stop_event = asyncio.Event()
        await asyncio.wait_for(
            adapter._connection_supervisor("api0", "Bearer old", "refresh0", "feed0"), timeout=3
        )

    asyncio.run(run())
    # A confirmed 61-second session resets the exponent; two short/unconfirmed
    # sessions then increase it. An unconfirmed socket must not reset backoff.
    assert delays == [0, 0, 1]


def test_authentication_rejection_refreshes_session_once():
    adapter = make_adapter()
    connects, refreshes = [], []

    def connect(auth, feed):
        adapter._connection_error = None
        connects.append((auth, feed))
        if len(connects) == 1:
            adapter._record_error(RuntimeError("Invalid Token"), context="server_frame")
            adapter._record_disconnect("subscription_error_frame", 1008, "Invalid Token")
            return
        adapter._stop_event.set()

    def refresh(api, refresh_token):
        refreshes.append(refresh_token)
        return api, "Bearer fresh", "refresh1", "feed1"

    _supervised(adapter, connect, refresh)
    assert connects == [("Bearer old", "feed0"), ("Bearer fresh", "feed1")]
    assert refreshes == ["refresh0"]
    assert adapter.session_refresh_count == 1
    assert adapter._auth_token == "Bearer fresh"


def test_failed_auth_session_refresh_is_retried_then_uses_existing_tokens():
    adapter = make_adapter()
    connects, attempts = [], []

    def connect(auth, feed):
        adapter._connection_error = None
        connects.append(auth)
        if len(connects) == 1:
            adapter._record_error(RuntimeError("Invalid Token"), context="server_frame")
            adapter._record_disconnect("subscription_error_frame", 1008, "Invalid Token")
            return
        adapter._stop_event.set()

    def refresh(api, refresh_token):
        attempts.append(1)
        if len(attempts) < 3:
            raise RuntimeError("generateToken failed: network")
        return api, "Bearer fresh", "refresh1", "feed1"

    adapter._max_refresh_failures = 5
    _supervised(adapter, connect, refresh)
    assert len(attempts) == 3
    assert connects == ["Bearer old", "Bearer fresh"]


def test_persistent_auth_refresh_failure_falls_back_to_existing_tokens():
    adapter = make_adapter()
    connects = []

    def connect(auth, feed):
        adapter._connection_error = None
        connects.append(auth)
        if len(connects) == 1:
            adapter._record_error(RuntimeError("Invalid Token"), context="server_frame")
            adapter._record_disconnect("subscription_error_frame", 1008, "Invalid Token")
            return
        adapter._stop_event.set()

    def refresh(api, refresh_token):
        raise RuntimeError("refresh endpoint down")

    adapter._max_refresh_failures = 3
    _supervised(adapter, connect, refresh)
    assert connects == ["Bearer old", "Bearer old"]
    assert adapter.session_refresh_count == 0


def test_stop_during_backoff_ends_supervisor_promptly():
    async def run():
        adapter = make_adapter()
        adapter._async_stop_event = asyncio.Event()
        adapter._backoff_delay = lambda attempt: 30.0
        adapter._connect_once = lambda auth, feed: adapter._record_disconnect("server_closed", 1001, "x")
        task = asyncio.create_task(adapter._connection_supervisor("api0", "Bearer old", "r", "f"))
        await asyncio.sleep(0.1)
        adapter._stop_event.set()
        adapter._async_stop_event.set()
        await asyncio.wait_for(task, timeout=2)

    asyncio.run(run())


# ---------------------------------------------------------------- backoff

def test_sdk_log_filter_redacts_private_key_tokens_and_client_code():
    from market_data.angelone_adapter import _SensitiveLogFilter

    record = logging.LogRecord(
        "smartConnect", logging.ERROR, __file__, 1,
        "Headers: {'X-PrivateKey': 'private-secret', 'x-feed-token': 'feed-secret'} "
        "Request: {'clientcode': 'AABJ123456', 'pin': '1234'}",
        (), None,
    )
    assert _SensitiveLogFilter().filter(record) is True
    message = record.getMessage()
    for secret in ("private-secret", "feed-secret", "AABJ123456", "1234"):
        assert secret not in message
    assert message.count("[REDACTED]") == 4



def test_recorded_error_is_redacted_from_health_snapshot():
    adapter = make_adapter()
    adapter._record_error(RuntimeError("X-PrivateKey: private-secret"))
    assert "private-secret" not in json.dumps(adapter.health_snapshot())
    assert "[REDACTED]" in json.dumps(adapter.health_snapshot())


def test_disconnect_reason_and_close_message_are_redacted_from_health_snapshot():
    adapter = make_adapter()
    adapter._record_disconnect(
        "connect_failed: X-PrivateKey: private-secret",
        1006,
        "x-feed-token: feed-secret",
    )
    snapshot = json.dumps(adapter.health_snapshot())
    assert "private-secret" not in snapshot
    assert "feed-secret" not in snapshot
    assert snapshot.count("[REDACTED]") == 2


def test_websocket_uses_only_angel_one_application_heartbeat():
    adapter = make_adapter()
    env = Env(script=feed_pong)
    with env.installed():
        adapter._connect_once("Bearer a", "feed")
    assert env.apps[0].run_kwargs["ping_interval"] == 0
    assert env.apps[0].run_kwargs["ping_timeout"] is None


def test_backoff_is_bounded_exponential_with_jitter():
    from config import settings

    adapter = make_adapter()
    adapter._rng = random.Random(7)
    base = max(0.5, float(settings.ws_reconnect_base_delay))
    jitter = min(max(0.0, float(settings.ws_reconnect_jitter)), 2.0) / 2.0
    for attempt in range(0, 14):
        raw = min(adapter._max_backoff, base * (2 ** min(attempt, 10)))
        samples = [adapter._backoff_delay(attempt) for _ in range(200)]
        assert all(0.5 <= s <= raw + 1e-9 for s in samples)
        assert all(s >= raw * (1.0 - jitter) - 1e-9 for s in samples)
        if jitter > 0:
            assert len(set(samples)) > 1  # jittered, so reconnects do not synchronise
    assert max(adapter._backoff_delay(50) for _ in range(50)) <= adapter._max_backoff


# ---------------------------------------------------------------- health / readiness
class FakeClient:
    def __init__(self, pong_age=1.0, connected=True, healthy=True):
        self.is_connected = connected
        self.is_healthy = healthy
        self.last_text_pong_at = datetime.now(IST) - timedelta(seconds=pong_age)
        self._tick_queue = None
        self.history_warmup_complete = True
        self.history_seeded_symbols = {"AAA"}
        self._token_to_symbol = {"1": "AAA"}
        self.history_metrics = {}
        self.symbols = ["AAA"]

    def health_snapshot(self):
        return {"healthy": self.is_healthy, "unhealthy_reasons": [] if self.is_healthy else ["heartbeat_timeout"]}


def test_feed_health_requires_connection_fresh_heartbeat_and_healthy_adapter():
    from datetime import timezone
    tick = datetime.now(timezone.utc)
    assert evaluate_feed_health(FakeClient(), tick, True)["feed_ok"] is True
    assert evaluate_feed_health(FakeClient(connected=False), tick, True)["feed_ok"] is False
    stale_pong = evaluate_feed_health(FakeClient(pong_age=120), tick, False)
    assert stale_pong["feed_ok"] is False and "heartbeat_stale" in stale_pong["unhealthy_reasons"]
    unhealthy = evaluate_feed_health(FakeClient(healthy=False), tick, False)
    assert unhealthy["feed_ok"] is False and "heartbeat_timeout" in unhealthy["unhealthy_reasons"]
    old_tick = tick - timedelta(seconds=600)
    assert evaluate_feed_health(FakeClient(), old_tick, True)["feed_ok"] is False
    assert evaluate_feed_health(None, tick, False)["feed_ok"] is False


def test_feed_health_rejects_stopped_tick_worker_and_excessive_queue_lag():
    from datetime import timezone

    client = FakeClient()
    client.health_snapshot = lambda: {
        "healthy": True,
        "unhealthy_reasons": [],
        "tick_worker_running": False,
        "tick_queue_delay_seconds": 0.2,
    }
    stopped = evaluate_feed_health(client, datetime.now(timezone.utc), False)
    assert stopped["feed_ok"] is False
    assert "tick_worker_stopped" in stopped["unhealthy_reasons"]

    client.health_snapshot = lambda: {
        "healthy": True,
        "unhealthy_reasons": [],
        "tick_worker_running": True,
        "tick_queue_delay_seconds": 12.0,
    }
    lagging = evaluate_feed_health(client, datetime.now(timezone.utc), False)
    assert lagging["feed_ok"] is False
    assert "tick_queue_lagging" in lagging["unhealthy_reasons"]


def test_real_adapter_with_stale_heartbeat_is_not_healthy_for_readiness():
    from datetime import timezone
    adapter = make_adapter()
    now = time.monotonic()
    adapter.is_connected = True
    adapter.subscription_confirmed = True
    adapter.expected_symbol_count = adapter.subscribed_symbol_count = SYMBOL_COUNT
    adapter.last_text_pong_at = datetime.now(IST)
    adapter._open_mono = adapter._subscribed_mono = now - 100
    adapter._ping_mono = adapter._unanswered_since = now - 60
    result = evaluate_feed_health(adapter, datetime.now(timezone.utc), False)
    assert result["feed_ok"] is False and "heartbeat_timeout" in result["unhealthy_reasons"]
    snapshot = adapter.health_snapshot()
    for key in ("connection_status", "last_tick_at", "last_ping_at", "last_pong_at", "reconnect_count",
                "last_disconnect_reason"):
        assert key in snapshot
    json.dumps(snapshot)  # must be JSON-serialisable for /ready and /health
    adapter._unanswered_since, adapter._ping_mono = None, now - 2
    assert evaluate_feed_health(adapter, datetime.now(timezone.utc), False)["feed_ok"] is True


def _ready_request():
    # Call the FastAPI endpoint directly with the same internal token contract
    # enforced for real HTTP requests.
    from types import SimpleNamespace
    return SimpleNamespace(headers={"X-Internal-API-Token": "ci-test-token"})


def _ready_body(client):
    import main
    from datetime import timezone
    state = {"websocket_client": client, "strategy": object(), "is_running": True,
             "database_status": "healthy", "feed_lock_owned": True,
             "last_tick_at": datetime.now(timezone.utc)}
    with mock.patch.dict(main.app_state, state), \
            mock.patch.dict("os.environ", {"INTERNAL_API_TOKEN": "ci-test-token"}):
        response = asyncio.run(main.readiness_check(_ready_request()))
    return response.status_code, json.loads(response.body)


def test_ready_endpoint_reports_ready_only_when_feed_is_healthy():
    status, body = _ready_body(FakeClient())
    assert status == 200 and body["ready"] is True

    status, body = _ready_body(FakeClient(pong_age=300))  # stale heartbeat
    assert status == 503 and body["ready"] is False and body["websocket_heartbeat_healthy"] is False

    status, body = _ready_body(FakeClient(healthy=False))  # adapter reports unhealthy/unconfirmed
    assert status == 503 and body["ready"] is False
    assert "heartbeat_timeout" in body["websocket_unhealthy_reasons"]

    status, body = _ready_body(FakeClient(connected=False))
    assert status == 503 and body["ready"] is False

    import main
    from datetime import timezone
    with mock.patch.dict(main.app_state, {
        "websocket_client": FakeClient(), "strategy": object(), "is_running": True,
        "database_status": "healthy", "feed_lock_owned": False,
        "last_tick_at": datetime.now(timezone.utc),
    }), mock.patch.dict("os.environ", {"INTERNAL_API_TOKEN": "ci-test-token"}):
        response = asyncio.run(main.readiness_check(_ready_request()))
    assert response.status_code == 503
    assert json.loads(response.body)["feed_lock_owned"] is False

def test_sensitive_redaction_is_scoped_to_angelone_sdk_loggers():
    from market_data.angelone_adapter import _install_sensitive_log_redaction

    access_logger = logging.getLogger("uvicorn.access")
    sdk_logger = logging.getLogger("SmartApi.smartConnect")
    access_filters_before = list(access_logger.filters)
    sdk_filters_before = list(sdk_logger.filters)
    sdk_marker_before = getattr(sdk_logger, "_angelone_redaction_installed", None)
    try:
        _install_sensitive_log_redaction()

        assert access_logger.filters == access_filters_before
        assert any(f.__class__.__name__ == "_SensitiveLogFilter" for f in sdk_logger.filters)

        access_record = logging.LogRecord(
            "uvicorn.access", logging.INFO, __file__, 1,
            '%s - "%s %s HTTP/%s" %d',
            ("127.0.0.1:1234", "GET", "/ping", "1.1", 204),
            None,
        )
        for log_filter in access_logger.filters:
            assert log_filter.filter(access_record) is True
        assert len(access_record.args) == 5

        sdk_record = logging.LogRecord(
            "SmartApi.smartConnect", logging.ERROR, __file__, 1,
            "Headers: {'X-PrivateKey': 'private-secret'}",
            (), None,
        )
        assert sdk_logger.filter(sdk_record) is True
        assert "private-secret" not in sdk_record.getMessage()
    finally:
        access_logger.filters[:] = access_filters_before
        sdk_logger.filters[:] = sdk_filters_before
        if sdk_marker_before is None:
            sdk_logger.__dict__.pop("_angelone_redaction_installed", None)
        else:
            sdk_logger._angelone_redaction_installed = sdk_marker_before

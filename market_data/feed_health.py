"""Market-data connectivity evaluation shared by /ready (pure, no I/O)."""
from datetime import datetime, timezone
from typing import Any, Optional

MAX_TICK_AGE_SECONDS = 180.0
MAX_PONG_AGE_SECONDS = 90.0
MAX_QUEUE_SIZE = 4000
MAX_TICK_QUEUE_DELAY_SECONDS = 10.0


def evaluate_feed_health(client: Any, last_tick_at: Optional[datetime], session_expected: bool,
                         now: Optional[datetime] = None) -> dict:
    """Decide whether market-data connectivity is healthy.

    The feed is healthy only if the socket is connected, the adapter reports a
    confirmed subscription with a fresh heartbeat, the text pong is recent, the tick
    queue is not saturated and (during the NSE session) ticks are fresh.
    """
    now = now or datetime.now(timezone.utc)
    tick_age = max(0.0, (now - last_tick_at).total_seconds()) if last_tick_at else None
    last_pong = getattr(client, "last_text_pong_at", None) if client else None
    pong_age = max(0.0, (now - last_pong.astimezone(timezone.utc)).total_seconds()) if last_pong else None
    queue = getattr(client, "_tick_queue", None) if client else None
    queue_size = queue.qsize() if queue is not None else 0

    market_data_fresh = bool(tick_age is not None and tick_age <= MAX_TICK_AGE_SECONDS)
    heartbeat_ok = bool(pong_age is not None and pong_age <= MAX_PONG_AGE_SECONDS)

    # Adapters that expose is_healthy (confirmed subscription + heartbeat monitor) must agree.
    # Older adapters/test doubles without it keep the previous behaviour.
    adapter_healthy = bool(getattr(client, "is_healthy", True)) if client else False
    snapshot = None
    if client is not None and callable(getattr(client, "health_snapshot", None)):
        try:
            snapshot = client.health_snapshot()
        except Exception:
            snapshot = None
            adapter_healthy = False

    worker_running = (snapshot.get("tick_worker_running") if snapshot and "tick_worker_running" in snapshot else None)
    queue_delay = snapshot.get("tick_queue_delay_seconds") if snapshot else None
    worker_ok = worker_running is not False
    queue_delay_ok = queue_delay is None or queue_delay <= MAX_TICK_QUEUE_DELAY_SECONDS
    feed_connected = bool(client and client.is_connected and heartbeat_ok and adapter_healthy
                          and worker_ok and queue_delay_ok and queue_size < MAX_QUEUE_SIZE)
    feed_ok = bool(feed_connected and (market_data_fresh if session_expected else True))

    reasons = []
    if not client or not client.is_connected:
        reasons.append("websocket_disconnected")
    if client and not heartbeat_ok:
        reasons.append("heartbeat_stale")
    if client and not adapter_healthy:
        reasons.extend(r for r in (snapshot or {}).get("unhealthy_reasons", ["adapter_unhealthy"])
                       if r not in reasons)
    if queue_size >= MAX_QUEUE_SIZE:
        reasons.append("tick_queue_saturated")
    if not worker_ok:
        reasons.append("tick_worker_stopped")
    if not queue_delay_ok:
        reasons.append("tick_queue_lagging")
    if session_expected and not market_data_fresh:
        reasons.append("market_data_stale")
    return {
        "feed_ok": feed_ok, "feed_connected": feed_connected, "heartbeat_ok": heartbeat_ok,
        "market_data_fresh": market_data_fresh, "tick_age": tick_age, "pong_age": pong_age,
        "queue_size": queue_size, "adapter_healthy": adapter_healthy,
        "tick_worker_running": worker_running, "tick_queue_delay_seconds": queue_delay,
        "unhealthy_reasons": reasons, "snapshot": snapshot,
    }

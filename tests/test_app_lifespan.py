def test_fastapi_registers_application_lifespan():
    from main import app, lifespan

    assert app.router.lifespan_context is lifespan


def test_readiness_market_session_window_is_weekday_only():
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from main import _nse_regular_session_expected

    ist = ZoneInfo("Asia/Kolkata")
    assert _nse_regular_session_expected(datetime(2026, 12, 16, 9, 15, tzinfo=ist))
    assert _nse_regular_session_expected(datetime(2026, 12, 16, 15, 29, tzinfo=ist))
    assert not _nse_regular_session_expected(datetime(2026, 12, 16, 15, 30, tzinfo=ist))
    assert not _nse_regular_session_expected(datetime(2026, 12, 19, 10, 0, tzinfo=ist))
    assert not _nse_regular_session_expected(datetime(2026, 12, 16, 9, 14, tzinfo=ist))

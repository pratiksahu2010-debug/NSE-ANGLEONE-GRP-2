"""Security regression tests for credential-safe logs and private diagnostics."""
import logging

from starlette.requests import Request

from main import _authorize_private_endpoint, ping
from market_data.angelone_adapter import _install_sensitive_log_redaction, _redact_sensitive_text


def _request(token=None):
    headers = []
    if token is not None:
        headers.append((b"x-internal-api-token", token.encode()))
    return Request({"type": "http", "method": "GET", "path": "/stats",
                    "headers": headers, "query_string": b"", "server": ("test", 80),
                    "client": ("test", 1234), "scheme": "http"})


def test_private_endpoints_fail_closed_without_internal_token(monkeypatch):
    monkeypatch.delenv("INTERNAL_API_TOKEN", raising=False)
    response = _authorize_private_endpoint(_request())
    assert response.status_code == 503


def test_private_endpoints_reject_wrong_token_and_accept_correct_token(monkeypatch):
    monkeypatch.setenv("INTERNAL_API_TOKEN", "test-secret-value")
    assert _authorize_private_endpoint(_request("wrong")).status_code == 401
    assert _authorize_private_endpoint(_request("test-secret-value")) is None


def test_sensitive_log_redaction_applies_to_propagated_sdk_records(caplog):
    _install_sensitive_log_redaction()
    logger = logging.getLogger("SmartApi.smartConnect")
    secret = "very-secret-private-key"
    with caplog.at_level(logging.ERROR, logger="SmartApi.smartConnect"):
        logger.error("request headers: {'X-PrivateKey': '%s'}", secret)
    assert secret not in caplog.text
    assert "[REDACTED]" in caplog.text


def test_public_health_endpoint_is_read_only_and_does_not_require_internal_token(monkeypatch):
    import asyncio
    from main import app_state, health_check

    monkeypatch.delenv("INTERNAL_API_TOKEN", raising=False)
    monkeypatch.setitem(app_state, "is_running", True)
    monkeypatch.setitem(app_state, "strategy", object())

    response = asyncio.run(health_check())
    assert response == {"status": "ok"}


def test_public_health_endpoint_reports_starting_before_app_initialization(monkeypatch):
    import asyncio
    from main import app_state, health_check
    from fastapi.responses import JSONResponse

    monkeypatch.setitem(app_state, "is_running", False)
    response = asyncio.run(health_check())
    assert isinstance(response, JSONResponse)
    assert response.status_code == 503



def test_ping_is_silent_http_204_and_has_no_runtime_side_effects():
    import asyncio

    response = asyncio.run(ping())
    assert response.status_code == 204
    assert response.body == b""
    assert response.headers.get("content-length") in (None, "0")


def test_sensitive_log_redaction_covers_api_feed_and_totp_token_fields():
    message = (
        "api_key=api-secret access_token=jwt-secret "
        "feed_token=feed-secret refresh_token=refresh-secret "
        "totp_secret=totp-secret"
    )
    redacted = _redact_sensitive_text(message)
    for secret in ("api-secret", "jwt-secret", "feed-secret", "refresh-secret", "totp-secret"):
        assert secret not in redacted
    assert redacted.count("[REDACTED]") == 5

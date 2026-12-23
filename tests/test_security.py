"""Security regression tests for credential-safe logs and private diagnostics."""
import logging

from starlette.requests import Request

from main import _authorize_private_endpoint
from market_data.angelone_adapter import _install_sensitive_log_redaction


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


def test_sensitive_redaction_preserves_uvicorn_access_log_format_args():
    _install_sensitive_log_redaction()
    logger = logging.getLogger("uvicorn.access")
    args = ("127.0.0.1:1234", "GET", "/health", "1.1", 200)
    record = logger.makeRecord(
        logger.name,
        logging.INFO,
        __file__,
        1,
        '%s - "%s %s HTTP/%s" %d',
        args,
        None,
    )

    assert record.args == args
    assert record.getMessage() == '127.0.0.1:1234 - "GET /health HTTP/1.1" 200'


def test_sensitive_redaction_still_sanitizes_angelone_factory_records():
    _install_sensitive_log_redaction()
    logger = logging.getLogger("SmartApi.smartConnect")
    secret = "factory-private-key"
    record = logger.makeRecord(
        logger.name,
        logging.ERROR,
        __file__,
        1,
        "headers: {'X-PrivateKey': '%s'}",
        (secret,),
        None,
    )

    assert secret not in record.getMessage()
    assert "[REDACTED]" in record.getMessage()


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

from datetime import date, timedelta

from market_data.angelone_adapter import AngelOneAdapter
from options.contract_selector import AngelOneOptionSelector


def test_underlying_resolution_ignores_non_eq_series_and_requires_fno_eligibility():
    adapter = AngelOneAdapter(["BANKBARODA"], lambda _: None)
    rows = [
        {"exch_seg": "NFO", "instrumenttype": "OPTSTK", "name": "BANKBARODA"},
        {"exch_seg": "NSE", "tradingsymbol": "BANKBARODA-AF", "token": "9713", "instrumenttype": "BE"},
        {"exch_seg": "NSE", "tradingsymbol": "BANKBARODA-BE", "token": "4763", "instrumenttype": "BE"},
        {"exch_seg": "NSE", "tradingsymbol": "BANKBARODA-BL", "token": "12243", "instrumenttype": "BE"},
        {"exch_seg": "NSE", "tradingsymbol": "BANKBARODA-EQ", "token": "4668", "instrumenttype": "EQ"},
        {"exch_seg": "NSE", "tradingsymbol": "BANKBARODA-IQ", "token": "27484", "instrumenttype": "BE"},
    ]

    assert adapter._resolve_underlying_tokens(rows) == {"4668": "BANKBARODA"}


def test_underlying_resolution_maps_index_and_checks_nfo_eligibility():
    adapter = AngelOneAdapter(["BANKNIFTY"], lambda _: None)
    rows = [
        {"exch_seg": "NFO", "instrumenttype": "OPTIDX", "name": "NIFTY BANK"},
        {"exch_seg": "NSE", "instrumenttype": "AMXIDX", "symbol": "Nifty Bank",
         "name": "Nifty Bank", "token": "99926009"},
    ]

    assert adapter._resolve_underlying_tokens(rows) == {"99926009": "BANKNIFTY"}


def test_option_selector_chooses_nearest_expiry_and_atm_contract_from_master():
    expiry = (date.today() + timedelta(days=14)).strftime("%d%b%Y").upper()
    rows = [
        {"exch_seg": "NFO", "instrumenttype": "OPTIDX", "name": "BANKNIFTY",
         "expiry": expiry, "strike": "2250000", "symbol": f"BANKNIFTY{expiry}22500CE",
         "token": "101", "lotsize": "30"},
        {"exch_seg": "NFO", "instrumenttype": "OPTIDX", "name": "BANKNIFTY",
         "expiry": expiry, "strike": "2260000", "symbol": f"BANKNIFTY{expiry}22600CE",
         "token": "102", "lotsize": "30"},
        {"exch_seg": "NFO", "instrumenttype": "OPTIDX", "name": "BANKNIFTY",
         "expiry": expiry, "strike": "2250000", "symbol": f"BANKNIFTY{expiry}22500PE",
         "token": "103", "lotsize": "30"},
    ]
    selector = AngelOneOptionSelector(master_rows=rows)

    result = selector.select("BANKNIFTY", "CALL", 22540)

    assert result["token"] == "101"
    assert result["strike"] == 22500
    assert result["option_type"] == "CE"
    assert result["exchange"] == "NFO"
    assert result["liquidity_confirmed"] is False
    assert result["premium_ltp"] is None


def test_option_selector_rejects_unknown_direction_and_invalid_spot():
    selector = AngelOneOptionSelector(master_rows=[])

    assert selector.select("BANKNIFTY", "BUY", 22500) is None
    assert selector.select("BANKNIFTY", "CALL", 0) is None



def test_index_alias_resolution_uses_shared_canonical_names_for_option_contracts():
    expiry = (date.today() + timedelta(days=14)).strftime("%d%b%Y").upper()
    rows = [
        {"exch_seg": "NFO", "instrumenttype": "OPTIDX", "name": "NIFTY BANK",
         "expiry": expiry, "strike": "2250000", "symbol": f"BANKNIFTY{expiry}22500CE",
         "token": "201", "lotsize": "30"},
    ]
    selector = AngelOneOptionSelector(master_rows=rows)
    result = selector.select("BANKNIFTY", "CALL", 22520)
    assert result is not None
    assert result["token"] == "201"
    assert result["underlying"] == "BANKNIFTY"


def test_index_underlying_ignores_non_amxidx_duplicate_rows():
    adapter = AngelOneAdapter(["BANKNIFTY"], lambda _: None)
    rows = [
        {"exch_seg": "NFO", "instrumenttype": "OPTIDX", "name": "NIFTY BANK"},
        {"exch_seg": "NSE", "instrumenttype": "AMXIDX", "symbol": "Nifty Bank",
         "name": "Nifty Bank", "token": "99926009"},
        {"exch_seg": "NSE", "instrumenttype": "", "symbol": "Nifty Bank",
         "name": "Nifty Bank", "token": "99926099"},
    ]
    assert adapter._resolve_underlying_tokens(rows) == {"99926009": "BANKNIFTY"}


def test_refresh_session_uses_generate_token_and_updates_rotated_refresh_token():
    class FakeAPI:
        def __init__(self):
            self.refresh_token = None
        def generateToken(self, token):
            assert token == "old-refresh"
            return {"status": True, "data": {
                "jwtToken": "new-jwt", "refreshToken": "new-refresh", "feedToken": "new-feed"
            }}
        def getfeedToken(self):
            return "new-feed"
        def setRefreshToken(self, token):
            self.refresh_token = token

    adapter = AngelOneAdapter(["BANKNIFTY"], lambda _: None)
    api = FakeAPI()
    refreshed_api, auth, refresh, feed = adapter._refresh_session(api, "old-refresh")
    assert refreshed_api is api
    assert auth == "Bearer new-jwt"
    assert refresh == "new-refresh"
    assert feed == "new-feed"
    assert api.refresh_token == "new-refresh"


def test_refresh_session_does_not_attempt_totp_for_transient_rate_limit_errors():
    class RateLimitedAPI:
        def generateToken(self, token):
            raise RuntimeError("403 Access denied because of exceeding rate limit")

    adapter = AngelOneAdapter(["BANKNIFTY"], lambda _: None)
    try:
        adapter._refresh_session(RateLimitedAPI(), "refresh-token")
    except RuntimeError as exc:
        assert "rate limit" in str(exc).lower()
    else:
        raise AssertionError("transient refresh errors must be retried, not trigger a TOTP login")


def test_legacy_cummins_name_resolves_to_official_nse_symbol():
    from options.contract_selector import canonical_underlying
    assert canonical_underlying("CUMMINS") == "CUMMINSIND"

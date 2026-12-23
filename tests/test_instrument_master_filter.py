"""Memory-bound instrument-master filtering regression tests."""

from market_data.angelone_adapter import _retain_configured_option_rows_in_place


def test_option_master_filter_compacts_existing_list_without_replacing_it():
    rows = [
        {"exch_seg": "NSE", "instrumenttype": "EQ", "name": "RELIANCE"},
        {"exch_seg": "NFO", "instrumenttype": "OPTSTK", "name": "RELIANCE"},
        {"exch_seg": "NFO", "instrumenttype": "OPTSTK", "name": "TCS"},
        {"exch_seg": "NFO", "instrumenttype": "FUTSTK", "name": "RELIANCE"},
        {"exch_seg": "NFO", "instrumenttype": "OPTIDX", "name": "NIFTY"},
        {"exch_seg": "BSE", "instrumenttype": "OPTSTK", "name": "RELIANCE"},
    ]
    original_identity = id(rows)

    retained = _retain_configured_option_rows_in_place(rows, {"RELIANCE", "NIFTY"})

    assert id(rows) == original_identity
    assert retained == 2
    assert rows == [
        {"exch_seg": "NFO", "instrumenttype": "OPTSTK", "name": "RELIANCE"},
        {"exch_seg": "NFO", "instrumenttype": "OPTIDX", "name": "NIFTY"},
    ]


def test_option_master_filter_handles_empty_and_no_match_lists():
    rows = [{"exch_seg": "NFO", "instrumenttype": "OPTSTK", "name": "TCS"}]
    assert _retain_configured_option_rows_in_place(rows, {"RELIANCE"}) == 0
    assert rows == []
    assert _retain_configured_option_rows_in_place([], {"NIFTY"}) == 0

from config import _get_default_universe, Settings


def test_default_universe_has_exactly_75_unique_symbols():
    symbols = [item.symbol for item in _get_default_universe()]
    assert len(symbols) == 75
    assert len(set(symbols)) == 75


def test_symbol_cap_defaults_to_75():
    assert Settings().max_active_symbols == 75

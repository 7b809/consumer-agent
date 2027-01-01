"""Unit tests for extracted trading-domain services."""
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from services.instrument_service import build_instrument_search_query, parse_calc_option_ticker
from services.candle_service import _find_exact_candle, _parse_valid_candle, calculate_fixed_range_volume_profile

IST = ZoneInfo("Asia/Kolkata")


def test_build_instrument_search_query_accepts_ce_and_pe():
    assert build_instrument_search_query("25400_CE") == "25400 CE"
    assert build_instrument_search_query("25400_PE") == "25400 PE"


@pytest.mark.parametrize("value", ["25400", "25400_CALL", "", None, "abc_CE"])
def test_build_instrument_search_query_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        build_instrument_search_query(value)


def test_parse_calc_option_ticker_extracts_identity():
    parsed = parse_calc_option_ticker("NSE:NIFTY261229P25350")
    assert parsed["underlying"] == "NIFTY"
    assert parsed["option_type"] == "PE"
    assert parsed["strike_price"] == 25350
    assert parsed["expiry_code"] == "261229"


def test_exact_candle_match_never_uses_previous_candle():
    target = datetime(2027, 1, 1, 12, 10, tzinfo=IST)
    candles = [
        ["2027-01-01T12:09:00+05:30", 100, 102, 99, 101, 10],
        ["2027-01-01T12:11:00+05:30", 101, 103, 100, 102, 12],
    ]
    assert _find_exact_candle(candles, target) is None


def test_exact_candle_match_returns_only_requested_timestamp():
    target = datetime(2027, 1, 1, 12, 10, tzinfo=IST)
    candles = [
        ["2027-01-01T12:09:00+05:30", 100, 102, 99, 101, 10],
        ["2027-01-01T12:10:00+05:30", 101, 104, 100, 103, 12],
    ]
    match = _find_exact_candle(candles, target)
    assert match is not None
    assert match["timestamp"] == target
    assert (match["open"], match["high"], match["low"], match["close"]) == (101, 104, 100, 103)


@pytest.mark.parametrize("candle", [
    ["2027-01-01T12:10:00+05:30", 0, 102, 99, 101, 10],
    ["2027-01-01T12:10:00+05:30", 100, 98, 99, 101, 10],
    ["bad-timestamp", 100, 102, 99, 101, 10],
])
def test_invalid_ohlc_or_timestamp_is_rejected(candle):
    assert _parse_valid_candle(candle) is None


def test_volume_profile_empty_input_is_not_found():
    result = calculate_fixed_range_volume_profile([], datetime(2027, 1, 1, 12, 10, tzinfo=IST))
    assert result["status"] == "not_found"

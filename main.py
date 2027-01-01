import asyncio
import json
import hashlib
import traceback
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from uuid import uuid4
from zoneinfo import ZoneInfo

import requests
from fastapi import BackgroundTasks, FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pymongo import DESCENDING, MongoClient

import upstox_client

from core.config import settings
from core.logger import get_logger, log_safe_error
from services.xmedge_signal_service import get_xmedge_signal_from_upstox

logger = get_logger(__file__)
IST = ZoneInfo("Asia/Kolkata")

PROTECTED_REQUEST_KEYS = {
    "request_id",
    "received_at",
    "received_at_ist",
    "http_method",
    "request_path",
    "content_type",
    "parse_status",
    "payload_format",
}


def normalize_underlying(value):
    """Normalize TradingView and Upstox index names for safe matching."""
    normalized = "".join(ch for ch in str(value or "").upper() if ch.isalnum())
    aliases = {
        "NIFTY50": "NIFTY",
        "NIFTY": "NIFTY",
        "SENSEX": "SENSEX",
    }
    return aliases.get(normalized, normalized)


def build_instrument_search_query(calc_strike):
    """Convert values such as 25400_CE into the search API query 25400 CE."""
    if not isinstance(calc_strike, str):
        raise ValueError("calc_strike is missing or invalid")
    value = calc_strike.strip().upper()
    parts = value.rsplit("_", 1)
    if len(parts) != 2 or parts[1] not in {"CE", "PE"}:
        raise ValueError("calc_strike must use STRIKE_CE or STRIKE_PE format")
    strike = parts[0].strip()
    if not strike or not strike.replace(".", "", 1).isdigit():
        raise ValueError("calc_strike contains an invalid strike")
    return f"{strike} {parts[1]}"


def parse_calc_option_ticker(value):
    """Parse TradingView ticker such as NSE:NIFTY261229P25350."""
    import re

    if value in (None, ""):
        return None
    if not isinstance(value, str):
        raise ValueError("calc_option_ticker must be a string")
    ticker = value.strip().upper()
    match = re.fullmatch(r"(NSE|BSE):(NIFTY|SENSEX)(\d{6})(C|P)(\d+(?:\.\d+)?)", ticker)
    if not match:
        raise ValueError("calc_option_ticker has an unsupported format")
    exchange, underlying, expiry_code, side_code, strike_text = match.groups()
    strike = float(strike_text)
    if not (strike > 0 and strike < float("inf")):
        raise ValueError("calc_option_ticker contains an invalid strike")
    return {
        "ticker": ticker,
        "exchange": exchange,
        "underlying": normalize_underlying(underlying),
        "expiry_code": expiry_code,
        "option_type": "CE" if side_code == "C" else "PE",
        "strike_price": strike,
    }


def validate_calc_option_ticker(row, metadata):
    """Ensure ticker strike/side/underlying agree with the calculated option."""
    parsed = parse_calc_option_ticker(row.get("calc_option_ticker"))
    if parsed is None:
        return None
    query = build_instrument_search_query(row.get("calc_strike"))
    strike_text, option_type = query.rsplit(" ", 1)
    if parsed["option_type"] != option_type:
        raise ValueError("calc_option_ticker option side does not match calc_strike")
    if abs(parsed["strike_price"] - float(strike_text)) > 0.000001:
        raise ValueError("calc_option_ticker strike does not match calc_strike")
    symbol = metadata.get("symbol", row.get("symbol"))
    symbol_text = str(symbol or "").strip().upper()
    underlying = symbol_text.split(":")[-1].strip()
    expected_exchange = symbol_text.split(":", 1)[0] if ":" in symbol_text else None
    if parsed["underlying"] != normalize_underlying(underlying):
        raise ValueError("calc_option_ticker underlying does not match metadata.symbol")
    if expected_exchange and parsed["exchange"] != expected_exchange:
        raise ValueError("calc_option_ticker exchange does not match metadata.symbol")
    return parsed


def compact_selected_instrument(instrument):
    """Return only the instrument fields required by downstream trading workflows."""
    if not isinstance(instrument, dict):
        return None

    allowed_fields = (
        "instrument_key",
        "trading_symbol",
        "name",
        "exchange",
        "expiry",
        "instrument_type",
        "strike_price",
        "lot_size",
        "underlying_key",
        "underlying_symbol",
    )
    return {field: instrument[field] for field in allowed_fields if field in instrument}



def _log_http_response_diagnostic(logger_instance, operation, response, request_id=None, params=None):
    """Log actionable HTTP failure details without exposing request credentials."""
    try:
        body = (response.text or "")[:3000]
    except Exception:
        body = "<response body unavailable>"
    logger_instance.error(
        "%s HTTP response diagnostic request_id=%s status=%s method=%s url=%s params=%s content_type=%s response_body=%s",
        operation,
        request_id or "N/A",
        getattr(response, "status_code", None),
        getattr(getattr(response, "request", None), "method", None) or "GET",
        getattr(response, "url", None),
        params or {},
        getattr(response, "headers", {}).get("Content-Type") if getattr(response, "headers", None) else None,
        body.replace("\\n", " ") if isinstance(body, str) else body,
    )

def search_instrument_for_webhook(row, metadata):
    """Search Upstox and return a compact, identity-checked option record."""
    calc_strike = row.get("calc_strike")
    symbol = metadata.get("symbol", row.get("symbol"))
    query = None
    underlying = None
    try:
        query = build_instrument_search_query(calc_strike)
        ticker_identity = validate_calc_option_ticker(row, metadata)
        underlying = str(symbol or "").strip().upper().split(":")[-1].strip()
        expected_underlying = normalize_underlying(underlying)
        if expected_underlying not in {"NIFTY", "SENSEX"}:
            return {
                "status": "error",
                "query": query,
                "underlying_symbol": underlying or None,
                "instrument_error_code": "unsupported_underlying",
            }
        api_key = (settings.INSTRUMENT_SEARCH_API_KEY or "").strip()
        if not api_key:
            raise RuntimeError("Instrument search API key is not configured")
        endpoint = settings.INSTRUMENT_SEARCH_BASE_URL.rstrip("/") + "/api/upstox/search"
        response = requests.get(
            endpoint,
            headers={"Accept": "application/json", "X-API-Key": api_key},
            params={"query": query, "records": 30, "page_number": 1},
            timeout=settings.INSTRUMENT_SEARCH_TIMEOUT_SECONDS,
        )
        if not response.ok:
            _log_http_response_diagnostic(
                logger, "Primary option instrument search", response,
                params={"query": query, "records": 30, "page_number": 1},
            )
            response.raise_for_status()
        try:
            payload = response.json()
        except ValueError as exc:
            raise ValueError("Instrument search returned invalid JSON") from exc
        results = payload.get("data", []) if isinstance(payload, dict) else []
        if not isinstance(results, list):
            raise ValueError("Instrument search response data is not a list")
        expected_strike = float(query.rsplit(" ", 1)[0])
        expected_type = query.rsplit(" ", 1)[1]
        candidates = []
        for item in results:
            if not isinstance(item, dict) or normalize_underlying(item.get("underlying_symbol")) != expected_underlying:
                continue
            try:
                item_strike = float(item.get("strike_price"))
            except (TypeError, ValueError):
                continue
            item_type = str(item.get("instrument_type") or "").strip().upper()
            if abs(item_strike - expected_strike) > 0.000001 or item_type != expected_type or not item.get("instrument_key"):
                continue
            candidates.append(item)
        expiry_validation_status = "not_applicable"
        if ticker_identity:
            def parsed_expiry_code(item):
                raw_expiry = item.get("expiry")
                if raw_expiry in (None, ""):
                    return None
                try:
                    return datetime.fromisoformat(str(raw_expiry)[:10]).date().strftime("%y%m%d")
                except (TypeError, ValueError):
                    return None

            known_expiries = [(item, parsed_expiry_code(item)) for item in candidates]
            known_expiries = [(item, code) for item, code in known_expiries if code]
            if known_expiries:
                candidates = [
                    item for item, code in known_expiries
                    if code == ticker_identity["expiry_code"]
                ]
                expiry_validation_status = "validated" if candidates else "mismatch"
            else:
                expiry_validation_status = "metadata_unavailable"
        selected = candidates[0] if candidates else None
        if selected is None:
            return {
                "status": "not_found",
                "query": query,
                "underlying_symbol": underlying,
                "instrument_error_code": "instrument_not_found_or_identity_mismatch",
            }
        result = {"status": "success", "query": query, "underlying_symbol": underlying}
        result.update(compact_selected_instrument(selected))
        if ticker_identity:
            result.update({
                "calc_option_ticker": ticker_identity["ticker"],
                "ticker_expiry_code": ticker_identity["expiry_code"],
                "ticker_validation_status": expiry_validation_status,
            })
        return result
    except requests.RequestException as exc:
        log_safe_error(logger, "Instrument search HTTP request", exc, __file__)
        return {
            "status": "error",
            "query": query,
            "underlying_symbol": underlying,
            "instrument_error_code": "http_request_failed",
        }
    except (ValueError, RuntimeError, TypeError) as exc:
        log_safe_error(logger, "Instrument search processing", exc, __file__)
        return {
            "status": "error",
            "query": query,
            "underlying_symbol": underlying,
            "instrument_error_code": "invalid_configuration_or_response_or_ticker",
        }


def _sdk_response_candles(response):
    """Read candle arrays from Upstox SDK model or dictionary responses."""
    data = getattr(response, "data", None)
    if data is None and isinstance(response, dict):
        data = response.get("data")
    candles = getattr(data, "candles", None)
    if candles is None and isinstance(data, dict):
        candles = data.get("candles")
    if candles is None and isinstance(response, dict):
        candles = response.get("candles")
    return candles if isinstance(candles, list) else []


def _upstox_history_api():
    configuration = upstox_client.Configuration()
    return upstox_client.HistoryV3Api(upstox_client.ApiClient(configuration))


def _record_date_and_time(record):
    date_value = record.get("date")
    if not date_value and record.get("session_ymd"):
        date_value = str(record["session_ymd"])
    date_value = str(date_value or "").strip()
    if len(date_value) == 8 and date_value.isdigit():
        date_value = date_value[:4] + "-" + date_value[4:6] + "-" + date_value[6:]
    st_time = str(record.get("st_time") or "").strip()
    if not date_value or not st_time:
        raise ValueError("Webhook date or st_time is missing")
    target = datetime.fromisoformat(date_value + "T" + st_time)
    if target.tzinfo is None:
        return target.replace(tzinfo=IST)
    return target.astimezone(IST)


def _parse_valid_candle(candle):
    """Parse one Upstox candle and reject malformed or invalid OHLC values."""
    if not isinstance(candle, (list, tuple)) or len(candle) < 5:
        return None
    try:
        raw_timestamp = str(candle[0])
        timestamp = datetime.fromisoformat(raw_timestamp)
        timezone_aware = timestamp.tzinfo is not None
        timestamp = timestamp.replace(tzinfo=IST) if not timezone_aware else timestamp.astimezone(IST)
        values = [float(candle[index]) for index in range(1, 5)]
        open_price, high_price, low_price, close_price = values
        if not all(value > 0 and value < float("inf") for value in values):
            return None
        if high_price < max(open_price, close_price, low_price) or low_price > min(open_price, close_price, high_price):
            return None
        return {
            "timestamp": timestamp,
            "open": open_price,
            "high": high_price,
            "low": low_price,
            "close": close_price,
            "timezone_aware": timezone_aware,
            "raw_timestamp": raw_timestamp,
        }
    except (TypeError, ValueError, IndexError, OverflowError):
        return None


def _find_exact_candle(candles, target_ist):
    for candle in candles:
        parsed = _parse_valid_candle(candle)
        if parsed and parsed["timestamp"] == target_ist:
            return parsed
    return None


def _find_latest_prior_candle(candles, target_ist):
    """Return the latest valid same-day candle strictly before target_ist."""
    eligible = []
    for candle in candles:
        parsed = _parse_valid_candle(candle)
        if not parsed:
            continue
        timestamp = parsed["timestamp"]
        if timestamp.date() == target_ist.date() and timestamp < target_ist:
            eligible.append(parsed)
    return max(eligible, key=lambda item: item["timestamp"]) if eligible else None


def _candle_diagnostic_summary(candles, target_ist):
    parsed = []
    raw_timestamps = []
    timezone_flags = []
    for candle in candles:
        if isinstance(candle, (list, tuple)) and candle:
            try:
                raw = str(candle[0])
                raw_timestamps.append(raw)
                dt = datetime.fromisoformat(raw)
                timezone_flags.append(dt.tzinfo is not None)
                dt = dt.replace(tzinfo=IST) if dt.tzinfo is None else dt.astimezone(IST)
                parsed.append(dt)
            except (TypeError, ValueError, OverflowError):
                continue
    closest = min(parsed, key=lambda dt: abs((dt - target_ist).total_seconds())) if parsed else None
    return {
        "candle_count": len(candles),
        "first_timestamp": raw_timestamps[0] if raw_timestamps else None,
        "last_timestamp": raw_timestamps[-1] if raw_timestamps else None,
        "timestamps_timezone_aware": sorted(set(timezone_flags)) if timezone_flags else [],
        "closest_timestamp": closest.isoformat() if closest else None,
    }


def _parse_volume_profile_candle(candle):
    """Parse Upstox [timestamp, O, H, L, C, volume, ...] data for profiling."""
    if not isinstance(candle, (list, tuple)) or len(candle) < 6:
        return None
    parsed = _parse_valid_candle(candle)
    if not parsed:
        return None
    try:
        volume = float(candle[5])
        if volume < 0 or volume != volume or volume in (float("inf"), float("-inf")):
            return None
        parsed["volume"] = volume
        return parsed
    except (TypeError, ValueError, OverflowError):
        return None


def calculate_fixed_range_volume_profile(candles, end_timestamp, lookback_bars=100, rows=24, value_area_pct=70.0):
    """Calculate POC/VAH/VAL using ApexFlow Pine's accurate range-volume distribution."""
    end_timestamp = end_timestamp.astimezone(IST) if end_timestamp.tzinfo else end_timestamp.replace(tzinfo=IST)
    parsed = []
    for candle in candles:
        item = _parse_volume_profile_candle(candle)
        if item and item["timestamp"] <= end_timestamp:
            parsed.append(item)
    # Deduplicate by candle timestamp and keep the latest returned record.
    by_timestamp = {item["timestamp"]: item for item in parsed}
    selected = sorted(by_timestamp.values(), key=lambda item: item["timestamp"])[-lookback_bars:]
    if not selected:
        return {
            "status": "not_found",
            "reason": "no_valid_volume_candles_at_or_before_profile_end",
            "lookback_bars": lookback_bars,
            "rows": rows,
            "value_area_pct": value_area_pct,
            "end_timestamp": end_timestamp.isoformat(),
        }

    range_high = max(item["high"] for item in selected)
    range_low = min(item["low"] for item in selected)
    bin_size = max((range_high - range_low) / rows, 0.05)
    bins = [0.0] * rows
    total_volume = 0.0

    for item in selected:
        volume = item["volume"]
        total_volume += volume
        if volume <= 0:
            continue
        bar_high, bar_low = item["high"], item["low"]
        bar_range = bar_high - bar_low
        if bar_range > 0:
            # Same as Pine accurate=true: allocate volume by overlap with each price row.
            for index in range(rows):
                row_low = range_low + index * bin_size
                row_high = row_low + bin_size
                overlap = min(bar_high, row_high) - max(bar_low, row_low)
                if overlap > 0:
                    bins[index] += volume * (overlap / bar_range)
        else:
            typical_price = (bar_high + bar_low + item["close"]) / 3.0
            index = max(0, min(rows - 1, int((typical_price - range_low) // bin_size)))
            bins[index] += volume

    max_volume = max(bins)
    poc_index = bins.index(max_volume)
    poc = range_low + (poc_index + 0.5) * bin_size

    target_volume = sum(bins) * (value_area_pct / 100.0)
    accumulated = max_volume
    upper_index = lower_index = poc_index
    while accumulated < target_volume:
        upper_volume = bins[upper_index + 1] if upper_index < rows - 1 else 0.0
        lower_volume = bins[lower_index - 1] if lower_index > 0 else 0.0
        if upper_volume + lower_volume == 0.0:
            break
        if upper_volume >= lower_volume:
            upper_index += 1
            accumulated += upper_volume
        else:
            lower_index -= 1
            accumulated += lower_volume

    return {
        "status": "success",
        "method": "accurate_range_distribution",
        "lookback_bars": lookback_bars,
        "bars_used": len(selected),
        "rows": rows,
        "value_area_pct": value_area_pct,
        "total_volume": round(total_volume, 4),
        "poc": round(poc, 2),
        "vah": round(range_low + (upper_index + 1) * bin_size, 2),
        "val": round(range_low + lower_index * bin_size, 2),
        "range_high": round(range_high, 2),
        "range_low": round(range_low, 2),
        "start_timestamp": selected[0]["timestamp"].isoformat(),
        "end_timestamp": selected[-1]["timestamp"].isoformat(),
    }


def _fetch_volume_profile_for_record(api, instrument_key, target_ist, profile_end, current_candles, is_intraday):
    """Load enough 1-minute history and calculate the profile through profile_end."""
    try:
        from datetime import timedelta
        from_date = (target_ist.date() - timedelta(days=10)).isoformat()
        if is_intraday:
            to_date = (target_ist.date() - timedelta(days=1)).isoformat()
            historical_response = api.get_historical_candle_data1(
                instrument_key, "minutes", "1", to_date, from_date
            )
            profile_candles = _sdk_response_candles(historical_response) + list(current_candles)
        else:
            to_date = target_ist.date().isoformat()
            historical_response = api.get_historical_candle_data1(
                instrument_key, "minutes", "1", to_date, from_date
            )
            profile_candles = _sdk_response_candles(historical_response)
        profile = calculate_fixed_range_volume_profile(profile_candles, profile_end)
        profile.update({
            "calculation_source": "historical_plus_intraday" if is_intraday else "historical_only",
            "requested_end_timestamp": profile_end.isoformat() if profile_end else None,
            "actual_end_timestamp": profile.get("end_timestamp"),
            "calculated_at": current_ist().isoformat(),
            "algorithm_version": "fixed_range_v1",
        })
        return profile
    except Exception as exc:
        log_safe_error(logger, "Upstox volume profile fetch", exc, __file__)
        return {
            "status": "error",
            "reason": "volume_profile_fetch_failed",
            "lookback_bars": 100,
            "rows": 24,
            "value_area_pct": 70.0,
            "end_timestamp": profile_end.isoformat() if profile_end else None,
        }


def _wait_for_required_candle_completion(target_ist):
    """Wait until the requested 1-minute candle and feed grace period have elapsed."""
    from datetime import timedelta
    grace_seconds = max(0.0, float(settings.CANDLE_COMPLETION_GRACE_SECONDS))
    available_at = target_ist + timedelta(minutes=1, seconds=grace_seconds)
    wait_seconds = max(0.0, (available_at - current_ist()).total_seconds())
    if wait_seconds > 0:
        logger.info("Waiting for required candle target=%s available_at=%s wait_seconds=%.2f",
                    target_ist.isoformat(), available_at.isoformat(), wait_seconds)
        time.sleep(wait_seconds)
    return available_at


def fetch_candle_data_for_record(record, historical=False):
    """Fetch only the exact completed 1-minute candle; never substitute another candle."""
    instrument_key = record.get("instrument_key")
    if not instrument_key:
        return {"candle_status": "skipped", "candle_error_code": "instrument_key_missing",
                "volume_profile": {"status": "skipped", "reason": "instrument_key_missing"}}
    target_ist = None
    try:
        target_ist = _record_date_and_time(record)
        api = _upstox_history_api()
        is_intraday = target_ist.date() == current_ist().date()
        attempts = 0
        if is_intraday:
            available_at = _wait_for_required_candle_completion(target_ist)
            retry_interval = max(0.1, float(settings.CANDLE_FETCH_RETRY_INTERVAL_SECONDS))
            retry_timeout = max(0.0, float(settings.CANDLE_FETCH_RETRY_TIMEOUT_SECONDS))
            deadline = time.monotonic() + retry_timeout
            candles, match, last_error = [], None, None
            while True:
                attempts += 1
                try:
                    response = api.get_intra_day_candle_data(instrument_key, "minutes", "1")
                    candles = _sdk_response_candles(response)
                    match = _find_exact_candle(candles, target_ist)
                    last_error = None
                except Exception as exc:
                    last_error = exc
                    log_safe_error(logger, "Upstox exact intraday candle retry", exc, __file__)
                if match is not None:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                time.sleep(min(retry_interval, remaining))
            if match is None and last_error is not None and not candles:
                raise last_error
            if match is None:
                diagnostics = _candle_diagnostic_summary(candles, target_ist)
                logger.warning("Exact candle unavailable instrument_key=%s target=%s attempts=%s closest=%s",
                               instrument_key, target_ist.isoformat(), attempts,
                               diagnostics["closest_timestamp"])
                return {
                    "candle_status": "not_found",
                    "candle_error_code": "exact_candle_unavailable_after_timeout",
                    "requested_candle_timestamp": target_ist.isoformat(),
                    "selected_candle_timestamp": None,
                    "candle_match_type": "not_found",
                    "candle_fetch_attempts": attempts,
                    "candle_available_after": available_at.isoformat(),
                    "volume_profile": {"status": "skipped",
                                       "reason": "required_exact_candle_unavailable",
                                       "requested_end_timestamp": target_ist.isoformat()},
                }
        elif historical:
            date_text = target_ist.date().isoformat()
            response = api.get_historical_candle_data1(instrument_key, "minutes", "1", date_text, date_text)
            candles = _sdk_response_candles(response)
            attempts = 1
            match = _find_exact_candle(candles, target_ist)
            if match is None:
                diagnostics = _candle_diagnostic_summary(candles, target_ist)
                logger.warning("Exact historical candle not found instrument_key=%s target=%s closest=%s",
                               instrument_key, target_ist.isoformat(), diagnostics["closest_timestamp"])
                return {
                    "candle_status": "not_found",
                    "candle_error_code": "exact_historical_candle_not_found",
                    "requested_candle_timestamp": target_ist.isoformat(),
                    "selected_candle_timestamp": None,
                    "candle_match_type": "not_found",
                    "candle_fetch_attempts": attempts,
                    "volume_profile": {"status": "skipped",
                                       "reason": "required_exact_candle_unavailable",
                                       "requested_end_timestamp": target_ist.isoformat()},
                }
        else:
            return {"candle_status": "error",
                    "candle_error_code": "historical_date_requires_backfill_mode",
                    "requested_candle_timestamp": target_ist.isoformat(),
                    "selected_candle_timestamp": None,
                    "candle_match_type": "error",
                    "volume_profile": {"status": "skipped",
                                       "reason": "historical_date_requires_backfill_mode"}}

        # Candle-dependent calculations run only after exact OHLC validation.
        volume_profile = _fetch_volume_profile_for_record(
            api, instrument_key, target_ist, match["timestamp"], candles, is_intraday
        )
        timestamp = match["timestamp"]
        o, h, l, c = match["open"], match["high"], match["low"], match["close"]
        pivot = (h + l + c) / 3
        return {
            "candle_status": "exact_match",
            "candle_match_type": "exact_match",
            "requested_candle_timestamp": target_ist.isoformat(),
            "selected_candle_timestamp": timestamp.isoformat(),
            "candle_timestamp": timestamp.isoformat(),
            "candle_fetch_attempts": attempts,
            "candle_data": f"O:{o:.2f} H:{h:.2f} L:{l:.2f} C:{c:.2f}",
            "ohlc": {"open": round(o, 2), "high": round(h, 2),
                     "low": round(l, 2), "close": round(c, 2)},
            "calc_s1": round((2 * pivot) - h, 2),
            "volume_profile": volume_profile,
        }
    except Exception as exc:
        log_safe_error(logger, "Upstox exact candle fetch", exc, __file__)
        return {
            "candle_status": "error",
            "candle_error_code": "historical_candle_fetch_failed" if historical else "intraday_candle_fetch_failed",
            "requested_candle_timestamp": target_ist.isoformat() if target_ist else None,
            "selected_candle_timestamp": None,
            "candle_match_type": "error",
            "volume_profile": {"status": "skipped", "reason": "required_exact_candle_unavailable"},
        }


def flatten_legacy_instrument_search(record):
    """Convert an earlier nested search object to root-level instrument fields."""
    search = record.get("instrument_search")
    if not isinstance(search, dict):
        return {}
    flattened = {key: search[key] for key in ("status", "query", "underlying_symbol") if key in search}
    selected = search.get("selected_instrument")
    if isinstance(selected, dict):
        flattened.update(compact_selected_instrument(selected))
    return flattened


client = None


def db():
    global client
    if client is None:
        client = MongoClient(
            settings.MONGO_URL,
            serverSelectionTimeoutMS=5000,
            tz_aware=True,
        )
        client.admin.command("ping")
        logger.info("MongoDB connected database=%s", settings.MONGO_DB_NAME)
    return client[settings.MONGO_DB_NAME]


def daily_webhook_collection():
    return db()[settings.MONGO_WEBHOOK_COLLECTION]


def webhook_jobs_collection():
    return db()[settings.MONGO_WEBHOOK_COLLECTION + "_jobs"]


def daily_api_error_collection():
    return db()[settings.MONGO_API_ERRORS_COLLECTION]


def order_placement_collection():
    return db()[settings.MONGO_ORDER_COLLECTION]


def order_trading_date(metadata, row):
    """Return the ISO trading date used as the daily order document key."""
    date_value = metadata.get("date") or row.get("date") or metadata.get("session_ymd")
    if date_value is None:
        raise ValueError("Webhook trading date is missing")
    date_text = str(date_value).strip()
    if len(date_text) == 8 and date_text.isdigit():
        return datetime.strptime(date_text, "%Y%m%d").date().isoformat()
    return datetime.fromisoformat(date_text[:10]).date().isoformat()


def build_order_tag(metadata, row):
    """Build DDMMYY_alert_N from the webhook session date and row index."""
    trading_date = datetime.fromisoformat(order_trading_date(metadata, row)).date()
    alert_no = row.get("index", row.get("row_id"))
    if alert_no is None or not str(alert_no).strip():
        raise ValueError("Webhook row index/row_id is missing")
    return f"{trading_date.strftime('%d%m%y')}_{settings.SANDBOX_ORDER_TAG_PREFIX}_{alert_no}"


def _find_existing_order(collection, trading_date, tag):
    """Check the daily array and legacy per-order documents during migration."""
    daily = collection.find_one(
        {"_id": trading_date, "orders.tag": tag},
        {"orders.$": 1},
    )
    if daily and daily.get("orders"):
        return daily["orders"][0]
    legacy = collection.find_one({"_id": tag})
    if legacy:
        return legacy
    return None


def _update_daily_order(collection, trading_date, tag, fields):
    """Best-effort update of one order embedded in its trading-date document."""
    try:
        result = collection.update_one(
            {"_id": trading_date, "orders.tag": tag},
            {"$set": {f"orders.$.{key}": value for key, value in fields.items()}},
        )
        if result.matched_count == 0:
            logger.warning("Sandbox order status update missed trading_date=%s tag=%s", trading_date, tag)
            return False
        return True
    except Exception as exc:
        log_safe_error(logger, "Sandbox daily order status persistence", exc, __file__)
        return False


def place_sandbox_order(metadata, row, request_id):
    """Persist an eligible signal and submit it only when explicitly enabled."""
    if not (row.get("is_valid") is True or str(row.get("valid") or "").strip().lower() == "valid"):
        return {"order_status": "skipped", "order_error_code": "signal_not_valid"}
    if row.get("status") != "success" or not row.get("instrument_key") or not row.get("trading_symbol"):
        return {"order_status": "skipped", "order_error_code": "instrument_not_resolved"}

    tag = None
    trading_date = None
    collection = None
    try:
        trading_date = order_trading_date(metadata, row)
        tag = build_order_tag(metadata, row)
        collection = order_placement_collection()
        now = current_ist()

        is_enabled = settings.SANDBOX_ORDERS_ENABLED is True
        initial_status = "pending" if is_enabled else "disabled"
        order_record = {
            "tag": tag,
            "request_id": request_id,
            "instrument_token": row["instrument_key"],
            "trading_symbol": row["trading_symbol"],
            "lot": settings.SANDBOX_ORDER_LOT,
            "status": initial_status,
            "created_at": now.astimezone(timezone.utc),
            "created_at_ist": now.isoformat(),
        }
        if not is_enabled:
            order_record.update({
                "reason": "sandbox_orders_disabled",
                "response": {
                    "message": "Sandbox order was not submitted because SANDBOX_ORDERS_ENABLED is false."
                },
                "completed_at": now.astimezone(timezone.utc),
            })

        try:
            collection.update_one(
                {"_id": trading_date, "orders.tag": {"$ne": tag}},
                {
                    "$setOnInsert": {
                        "trading_date": trading_date,
                        "created_at": now.astimezone(timezone.utc),
                    },
                    "$push": {"orders": order_record},
                    "$inc": {"order_count": 1},
                    "$set": {"updated_at": now.astimezone(timezone.utc)},
                },
                upsert=True,
            )
        except Exception as reserve_exc:
            from pymongo.errors import DuplicateKeyError

            if not isinstance(reserve_exc, DuplicateKeyError):
                raise
            existing = _find_existing_order(collection, trading_date, tag)
            if existing is None:
                raise
            logger.warning(
                "Sandbox order duplicate suppressed request_id=%s date=%s tag=%s status=%s",
                request_id, trading_date, tag, existing.get("status"),
            )
            return {
                "order_status": "duplicate_suppressed",
                "order_tag": tag,
                "order_error_code": "order_tag_already_processed",
                "order_response": existing.get("response"),
                "order_http_status": existing.get("http_status"),
            }

        existing = _find_existing_order(collection, trading_date, tag)
        if existing and existing.get("request_id") != request_id:
            logger.warning(
                "Sandbox order duplicate suppressed request_id=%s date=%s tag=%s status=%s",
                request_id, trading_date, tag, existing.get("status"),
            )
            return {
                "order_status": "duplicate_suppressed",
                "order_tag": tag,
                "order_error_code": "order_tag_already_processed",
                "order_response": existing.get("response"),
                "order_http_status": existing.get("http_status"),
            }

        if not is_enabled:
            logger.info(
                "Sandbox order not submitted request_id=%s date=%s tag=%s reason=feature_disabled",
                request_id, trading_date, tag,
            )
            return {
                "order_status": "disabled",
                "order_tag": tag,
                "order_error_code": "sandbox_orders_disabled",
                "order_response": order_record["response"],
            }

        if not (settings.SANDBOX_API_TOKEN or "").strip():
            error_code = "sandbox_api_token_not_configured"
            logger.error(
                "Sandbox order not submitted request_id=%s date=%s tag=%s reason=%s",
                request_id, trading_date, tag, error_code,
            )
            _update_daily_order(collection, trading_date, tag, {
                "status": "error",
                "error_code": error_code,
                "response": {"message": "Sandbox API token is not configured."},
                "completed_at": current_ist().astimezone(timezone.utc),
            })
            return {"order_status": "error", "order_tag": tag, "order_error_code": error_code}

        if settings.SANDBOX_ORDER_LOT <= 0:
            error_code = "invalid_sandbox_order_lot"
            logger.error(
                "Sandbox order not submitted request_id=%s date=%s tag=%s reason=%s",
                request_id, trading_date, tag, error_code,
            )
            _update_daily_order(collection, trading_date, tag, {
                "status": "error",
                "error_code": error_code,
                "response": {"message": "SANDBOX_ORDER_LOT must be greater than zero."},
                "completed_at": current_ist().astimezone(timezone.utc),
            })
            return {"order_status": "error", "order_tag": tag, "order_error_code": error_code}

        endpoint = settings.SANDBOX_ORDER_URL.rstrip("/") + "/api/external/v1/orders/place"
        order_payload = {
            "api_token": settings.SANDBOX_API_TOKEN,
            "instrument_token": row["instrument_key"],
            "trading_symbol": row["trading_symbol"],
            "lot": settings.SANDBOX_ORDER_LOT,
            "tag": tag,
        }
        logger.info(
            "Sandbox order request started request_id=%s date=%s tag=%s instrument_token=%s lot=%s",
            request_id, trading_date, tag, row["instrument_key"], settings.SANDBOX_ORDER_LOT,
        )
        try:
            response = requests.post(
                endpoint,
                json=order_payload,
                headers={"Accept": "application/json"},
                timeout=settings.SANDBOX_ORDER_TIMEOUT_SECONDS,
            )
            try:
                response_body = response.json()
            except ValueError:
                response_body = {"raw_text": response.text[:4000]}
            result_status = "success" if 200 <= response.status_code < 300 else "error"
            _update_daily_order(collection, trading_date, tag, {
                "status": result_status,
                "http_status": response.status_code,
                "response": response_body,
                "completed_at": current_ist().astimezone(timezone.utc),
            })
            logger.info(
                "Sandbox order completed request_id=%s date=%s tag=%s status=%s http_status=%s",
                request_id, trading_date, tag, result_status, response.status_code,
            )
            return {
                "order_status": result_status,
                "order_tag": tag,
                "order_http_status": response.status_code,
                "order_response": response_body,
            }
        except requests.RequestException as exc:
            log_safe_error(logger, "Sandbox order HTTP request", exc, __file__)
            error_code = "sandbox_http_request_failed"
            _update_daily_order(collection, trading_date, tag, {
                "status": "error",
                "error_code": error_code,
                "error_type": type(exc).__name__,
                "response": {"message": "Sandbox HTTP request failed.", "exception_type": type(exc).__name__},
                "completed_at": current_ist().astimezone(timezone.utc),
            })
            return {"order_status": "error", "order_tag": tag, "order_error_code": error_code}
    except Exception as exc:
        log_safe_error(logger, "Sandbox order placement processing", exc, __file__)
        result = {"order_status": "error", "order_error_code": "sandbox_order_processing_failed"}
        if tag:
            result["order_tag"] = tag
        return result


def record_api_failure(request, exception, stage, status_code=500, request_id=None):
    """Best-effort append of an API failure to one document per IST date."""
    occurred_ist = current_ist()
    occurred_utc = occurred_ist.astimezone(timezone.utc)
    received_date = occurred_ist.date().isoformat()
    failure = {
        "failure_id": str(uuid4()),
        "request_id": request_id,
        "occurred_at": occurred_utc,
        "occurred_at_ist": occurred_ist.isoformat(),
        "http_method": getattr(request, "method", None),
        "request_path": str(getattr(getattr(request, "url", None), "path", "")),
        "stage": stage,
        "status_code": status_code,
        "exception_type": type(exception).__name__,
    }
    try:
        daily_api_error_collection().update_one(
            {"_id": received_date},
            {
                "$setOnInsert": {"received_date": received_date, "created_at": occurred_utc},
                "$set": {"last_failure_at": occurred_utc, "last_failure_at_ist": occurred_ist.isoformat()},
                "$inc": {"failure_count": 1},
                "$push": {"errors": failure},
            },
            upsert=True,
        )
        logger.error(
            "API failure recorded request_id=%s date=%s stage=%s exception_type=%s status=%s",
            request_id, received_date, stage, type(exception).__name__, status_code,
        )
        if hasattr(request, "state"):
            request.state.api_failure_recorded = True
    except Exception as storage_exc:
        log_safe_error(logger, "API failure record persistence", storage_exc, __file__)
        logger.error(
            "API failure could not be persisted request_id=%s stage=%s original_exception_type=%s",
            request_id, stage, type(exception).__name__,
        )


def connect_database():
    collection = daily_webhook_collection()
    webhook_jobs_collection().create_index([("idempotency_key", 1)], unique=True, name="unique_webhook_idempotency_key")
    webhook_jobs_collection().create_index([("status", 1), ("created_at", 1)], name="webhook_job_queue")
    collection.create_index(
        [("received_date", DESCENDING)],
        unique=True,
        name="unique_received_date",
    )
    order_placement_collection().create_index(
        [("orders.tag", 1)], unique=True, sparse=True, name="unique_daily_sandbox_order_tag"
    )
    logger.info(
        "Daily webhook collection ready raw_payload_storage=%s sandbox_orders_enabled=%s",
        settings.SAVE_RAW_WEBHOOK_DATA,
        settings.SANDBOX_ORDERS_ENABLED,
    )


def current_ist():
    return datetime.now(IST)


def update_daily_request_counters(received_date, received_utc, received_ist, increments):
    """Update daily totals even when a request is rejected before row storage."""
    daily_webhook_collection().update_one(
        {"_id": received_date},
        {
            "$setOnInsert": {"received_date": received_date, "created_at": received_utc},
            "$set": {
                "last_received_at": received_utc,
                "last_received_at_ist": received_ist.isoformat(),
                "raw_payload_storage_enabled": settings.SAVE_RAW_WEBHOOK_DATA,
            },
            "$inc": increments,
        },
        upsert=True,
    )


def normalize_webhook_payload(payload):
    """Return (metadata, row, payload_format) for supported webhook contracts."""
    if not isinstance(payload, dict):
        raise ValueError("Webhook JSON must be an object")

    if "metadata" in payload or "row" in payload:
        metadata = payload.get("metadata")
        row = payload.get("row")
        if not isinstance(metadata, dict):
            raise ValueError("Webhook metadata must be a JSON object")
        if not isinstance(row, dict):
            raise ValueError("Webhook row must be a JSON object")
        return metadata, row, "metadata_row_v1"

    rows = payload.get("rows")
    if not isinstance(rows, list):
        raise ValueError("Webhook must contain metadata+row or a rows array")
    if len(rows) != 1:
        raise ValueError("Exactly one signal row is required per webhook request")
    if not isinstance(rows[0], dict):
        raise ValueError("The single signal row must be a JSON object")

    legacy_metadata = {key: value for key, value in payload.items() if key != "rows"}
    return legacy_metadata, rows[0], "legacy_rows_v1"


def save_webhook_request(request, metadata, row, payload_format, request_id):
    """Append one flattened signal row while preserving nulls and dynamic keys."""
    received_ist = current_ist()
    received_utc = received_ist.astimezone(timezone.utc)
    received_date = received_ist.date().isoformat()

    request_entry = {}
    for k, v in metadata.items():
        if k not in PROTECTED_REQUEST_KEYS:
            request_entry[k] = v
    for k, v in row.items():
        if k not in PROTECTED_REQUEST_KEYS:
            request_entry[k] = v

    request_entry.update({
        "request_id": request_id,
        "received_at": received_utc,
        "received_at_ist": received_ist.isoformat(),
        "http_method": request.method,
        "request_path": request.url.path,
        "content_type": request.headers.get("content-type"),
        "parse_status": "valid_json",
        "payload_format": payload_format,
    })

    update = {
        "$setOnInsert": {"received_date": received_date, "created_at": received_utc},
        "$set": {
            "last_received_at": received_utc,
            "last_received_at_ist": received_ist.isoformat(),
            "raw_payload_storage_enabled": settings.SAVE_RAW_WEBHOOK_DATA,
        },
        "$inc": {"request_count": 1, "valid_json_count": 1, "total_rows_received": 1},
    }
    search_snapshot = {
        key: row[key] for key in (
            "status", "query", "underlying_symbol", "instrument_key", "trading_symbol",
            "calc_option_ticker", "ticker_expiry_code", "ticker_validation_status",
            "name", "exchange", "expiry", "instrument_type", "strike_price", "lot_size",
            "underlying_key", "candle_status", "candle_timestamp", "requested_candle_timestamp",
            "selected_candle_timestamp", "candle_match_type", "candle_data", "calc_s1",
            "instrument_error_code", "candle_error_code", "volume_profile", "xmedge_signal",
        ) if key in row
    }
    search_snapshot.update({
        "request_id": request_id,
        "received_at": received_utc,
        "received_at_ist": received_ist.isoformat(),
        "symbol": metadata.get("symbol", row.get("symbol")),
        "calc_strike": row.get("calc_strike"),
        "st_time": row.get("st_time"),
        "date": metadata.get("date", row.get("date")),
    })
    update["$push"] = {"instrument_searches": search_snapshot}
    if settings.SAVE_RAW_WEBHOOK_DATA:
        update["$push"]["raw_requests"] = request_entry

    daily_webhook_collection().update_one({"_id": received_date}, update, upsert=True)
    logger.info(
        "Webhook row appended request_id=%s date=%s format=%s row_index=%s "
        "calc_strike=%s pair=%s raw_saved=%s",
        request_id,
        received_date,
        payload_format,
        row.get("index", row.get("row_id")),
        row.get("calc_strike"),
        row.get("pair"),
        settings.SAVE_RAW_WEBHOOK_DATA,
    )
    return {
        "request_id": request_id,
        "document_id": received_date,
        "received_date": received_date,
        "stored_rows": 1 if settings.SAVE_RAW_WEBHOOK_DATA else 0,
        "raw_payload_saved": settings.SAVE_RAW_WEBHOOK_DATA,
        "payload_format": payload_format,
    }


def _parse_sort_timestamp(value):
    """Normalize datetime, ISO string, or missing values for safe sorting."""
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    if isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip())
            return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
        except ValueError:
            pass
    return datetime.min.replace(tzinfo=timezone.utc)


def _format_calc_s1(value):
    """Safely format calc_s1 for display; returns None if missing/non-numeric."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str) and not value.strip():
        return None
    try:
        num = float(value)
        if num != num or num in (float("inf"), float("-inf")):
            return None
        return f"{num:.2f}"
    except (TypeError, ValueError):
        return None


@asynccontextmanager
async def lifespan(app):
    logger.info("Agent C1 startup initiated")
    try:
        connect_database()
    except Exception as exc:
        log_safe_error(logger, "Application startup database connection", exc, __file__)
        raise RuntimeError("Agent C1 startup failed: database unavailable") from None

    recovery_task = asyncio.create_task(recover_queued_webhook_jobs())
    logger.info("Agent C1 started; queued webhook recovery scheduled")
    yield

    recovery_task.cancel()
    if client:
        client.close()
        logger.info("MongoDB connection closed")
    logger.info("Agent C1 stopped")


app = FastAPI(
    title="Agent C1 TradingView Payload Collector",
    version="3.6.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def safe_exception_middleware(request: Request, call_next):
    try:
        response = await call_next(request)
        if response.status_code >= 400 and not getattr(request.state, "api_failure_recorded", False):
            record_api_failure(
                request,
                RuntimeError("API returned error response"),
                "error_http_response",
                response.status_code,
            )
        return response
    except Exception as exc:
        record_api_failure(request, exc, "unhandled_request_exception", 500)
        log_safe_error(logger, "Unhandled request error", exc, __file__)
        logger.error("Unhandled exception traceback:\n%s", traceback.format_exc())
        return JSONResponse(status_code=500, content={"detail": "Internal server error"})


app.mount("/static", StaticFiles(directory=str(settings.STATIC)), name="static")
templates = Jinja2Templates(directory=str(settings.TEMPLATES))


def build_webhook_idempotency_key(metadata, row, payload):
    """Stable TradingView alert identity, independent of HTTP retry/request UUID."""
    identity = {
        "source": metadata.get("source") or payload.get("source"),
        "symbol": metadata.get("symbol") or row.get("symbol"),
        "timeframe": metadata.get("timeframe"),
        "session_ymd": metadata.get("session_ymd") or metadata.get("date") or row.get("date"),
        "row_index": row.get("index", row.get("row_id")),
        "st_time": row.get("st_time"),
        "calc_strike": row.get("calc_strike"),
        "xm_signal": row.get("xm_signal"),
        "xm_time": row.get("xm_time"),
    }
    # If the alert does not expose a row index, the complete normalized payload
    # still provides a deterministic retry key.
    if identity["row_index"] is None:
        identity["payload"] = payload
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def persist_webhook_intake(request, payload, metadata, row, payload_format, idempotency_key):
    """Durably save the original TradingView payload and a queued processing record."""
    received_ist = current_ist()
    received_utc = received_ist.astimezone(timezone.utc)
    received_date = received_ist.date().isoformat()
    request_id = str(uuid4())
    job = {
        "idempotency_key": idempotency_key,
        "request_id": request_id,
        "received_date": received_date,
        "created_at": received_utc,
        "created_at_ist": received_ist.isoformat(),
        "status": "queued",
        "original_payload": payload,
        "metadata": metadata,
        "row": row,
        "payload_format": payload_format,
        "http_method": request.method,
        "request_path": request.url.path,
        "content_type": request.headers.get("content-type"),
    }
    try:
        webhook_jobs_collection().insert_one(job)
        raw_entry = {**metadata, **row}
        raw_entry.update({
            "original_payload": payload,
            "request_id": request_id,
            "idempotency_key": idempotency_key,
            "received_at": received_utc,
            "received_at_ist": received_ist.isoformat(),
            "http_method": request.method,
            "request_path": request.url.path,
            "content_type": request.headers.get("content-type"),
            "parse_status": "valid_json",
            "payload_format": payload_format,
            "processing_status": "queued",
        })
        search_entry = {
            "request_id": request_id,
            "idempotency_key": idempotency_key,
            "received_at": received_utc,
            "received_at_ist": received_ist.isoformat(),
            "symbol": metadata.get("symbol", row.get("symbol")),
            "calc_strike": row.get("calc_strike"),
            "st_time": row.get("st_time"),
            "date": metadata.get("date", row.get("date")),
            "status": "queued",
            "processing_status": "queued",
        }
        daily_webhook_collection().update_one(
            {"_id": received_date},
            {
                "$setOnInsert": {"received_date": received_date, "created_at": received_utc},
                "$set": {
                    "last_received_at": received_utc,
                    "last_received_at_ist": received_ist.isoformat(),
                    "raw_payload_storage_enabled": True,
                },
                "$inc": {"request_count": 1, "valid_json_count": 1, "total_rows_received": 1},
                "$push": {"raw_requests": raw_entry, "instrument_searches": search_entry},
            },
            upsert=True,
        )
        return {"request_id": request_id, "received_date": received_date, "duplicate": False}
    except Exception:
        # A duplicate idempotency key means TradingView retried an already accepted alert.
        existing = webhook_jobs_collection().find_one({"idempotency_key": idempotency_key})
        if existing:
            return {
                "request_id": existing["request_id"],
                "received_date": existing["received_date"],
                "duplicate": True,
            }
        raise


def _xmedge_target_datetime(row, metadata):
    """Always evaluate XM Edge at the webhook's original ST timestamp."""
    raw_date = metadata.get('date') or metadata.get('session_ymd') or row.get('date')
    if raw_date is None:
        raise ValueError('Webhook date is missing for XM Edge timestamp cutoff')
    date_text = str(raw_date).strip()
    trading_date = datetime.strptime(date_text, '%Y%m%d').date() if len(date_text) == 8 and date_text.isdigit() else datetime.fromisoformat(date_text[:10]).date()
    st_time = str(row.get('st_time') or '').strip()
    if not st_time:
        raise ValueError('Webhook is missing st_time cutoff')
    if len(st_time.split(':')) == 2:
        st_time += ':00'
    return f'{trading_date.isoformat()} {st_time}'

def calculate_xmedge_with_retries(row, metadata, request_id, max_attempts=3):
    """Run the independent signal calculation with at most three attempts."""
    instrument_key = row.get('instrument_key')
    if not instrument_key: return {'status': 'skipped', 'reason': 'instrument_key_missing'}
    target_datetime = _xmedge_target_datetime(row, metadata)
    mode = 'live' if target_datetime is None else 'historical'
    for attempt in range(1, max_attempts + 1):
        started = time.monotonic()
        try:
            result = get_xmedge_signal_from_upstox(instrument_key=instrument_key, target_datetime=target_datetime, unit='minutes', interval='1', lookback_days=21, batch_days=7)
            if not isinstance(result, dict): raise TypeError('XM Edge service returned a non-dictionary result')
            result.setdefault('status', 'success' if result.get('signal_type') else 'no_signal')
            logger.info('XM Edge completed request_id=%s mode=%s attempt=%s elapsed=%.2fs signal=%s', request_id, mode, attempt, time.monotonic()-started, result.get('signal_type') or 'NONE')
            return result
        except Exception as exc:
            log_safe_error(logger, f'XM Edge attempt {attempt}/{max_attempts}', exc, __file__)
            logger.warning('XM Edge retry request_id=%s mode=%s attempt=%s/%s', request_id, mode, attempt, max_attempts)
            if attempt < max_attempts: time.sleep(min(2 ** (attempt - 1), 4))
    return {'status': 'error', 'error_type': 'calculation_failed', 'attempts': max_attempts, 'instrument_key': instrument_key, 'mode': mode}


def _search_matching_option_instrument(primary, opposite_type):
    """Resolve the opposite option with identical underlying, strike and expiry."""
    strike = primary.get("strike_price")
    underlying = primary.get("underlying_symbol")
    expiry = primary.get("expiry")
    if strike is None or not expiry or not underlying:
        raise ValueError("Selected option is missing strike, underlying or expiry metadata")
    query = f"{float(strike):g} {opposite_type}"
    endpoint = settings.INSTRUMENT_SEARCH_BASE_URL.rstrip("/") + "/api/upstox/search"
    response = requests.get(
        endpoint,
        headers={"Accept": "application/json", "X-API-Key": (settings.INSTRUMENT_SEARCH_API_KEY or "").strip()},
        params={"query": query, "records": 30, "page_number": 1},
        timeout=settings.INSTRUMENT_SEARCH_TIMEOUT_SECONDS,
    )
    if not response.ok:
        _log_http_response_diagnostic(
            logger, "Opposite option instrument search", response,
            params={"query": query, "records": 30, "page_number": 1},
        )
        response.raise_for_status()
    try:
        payload = response.json()
    except ValueError as exc:
        raise ValueError(
            f"Opposite option search returned invalid JSON (HTTP {response.status_code})"
        ) from exc
    results = payload.get("data", []) if isinstance(payload, dict) else []
    expected_expiry = str(expiry)[:10]
    matches = []
    for item in results if isinstance(results, list) else []:
        try:
            same_strike = abs(float(item.get("strike_price")) - float(strike)) < 0.000001
        except (TypeError, ValueError):
            continue
        if (same_strike
            and str(item.get("instrument_type") or "").upper() == opposite_type
            and normalize_underlying(item.get("underlying_symbol")) == normalize_underlying(underlying)
            and str(item.get("expiry") or "")[:10] == expected_expiry
            and item.get("instrument_key")):
            matches.append(item)
    if not matches:
        raise LookupError(f"Matching {opposite_type} not found for strike={strike} expiry={expected_expiry}")
    return compact_selected_instrument(matches[0])


def _market_analysis_instrument(label, instrument, target_record, metadata, request_id, historical):
    """Build candle, fixed-range VP and independent XM Edge snapshot for one instrument."""
    instrument = instrument or {}
    key = instrument.get("instrument_key")
    symbol = instrument.get("trading_symbol")
    result = {
        "instrument_key": key,
        "trading_symbol": symbol,
        "status": "pending",
    }
    if not key:
        return {**result, "status": "error", "error": "instrument_key_missing"}
    context = dict(metadata)
    context.update(target_record)
    context.update(instrument)
    try:
        candle_result = fetch_candle_data_for_record(context, historical=historical)
        signal_result = calculate_xmedge_with_retries(
            row=context, metadata=metadata, request_id=f"{request_id}:{label}", max_attempts=3
        )
        result.update({
            "status": "success" if candle_result.get("candle_status") not in {"error", "not_found"} else "partial",
            "candle_data": candle_result.get("candle_data"),
            "candle_status": candle_result.get("candle_status"),
            "candle_match_type": candle_result.get("candle_match_type"),
            "requested_candle_timestamp": candle_result.get("requested_candle_timestamp"),
            "selected_candle_timestamp": candle_result.get("selected_candle_timestamp"),
            "candle_timestamp": candle_result.get("candle_timestamp"),
            "ohlc": candle_result.get("ohlc"),
            "volume_profile": candle_result.get("volume_profile"),
            "xmedge_signal": signal_result,
        })
        return result
    except Exception as exc:
        log_safe_error(logger, f"Market analysis {label}", exc, __file__)
        return {**result, "status": "error", "error_type": type(exc).__name__}


def build_market_analysis(row, metadata, request_id, historical=False):
    """Create a synchronized three-instrument snapshot at the webhook ST timestamp."""
    target = _record_date_and_time({**metadata, **row})
    selected = compact_selected_instrument(row)
    snapshot = {
        "status": "processing",
        "requested_st_time": row.get("st_time"),
        "requested_timestamp": target.isoformat(),
        "settings": {"xmedge_lookback_days": 21, "xmedge_batch_days": 7,
                     "volume_profile_lookback_bars": 100, "volume_profile_rows": 24,
                     "volume_profile_value_area_pct": 70.0},
        "instruments": {},
    }
    try:
        option_type = str(selected.get("instrument_type") or "").upper()
        opposite_type = "PE" if option_type == "CE" else "CE"
        opposite = _search_matching_option_instrument(selected, opposite_type)
    except Exception as exc:
        log_safe_error(logger, "Market analysis opposite option lookup", exc, __file__)
        opposite = {
            "status": "error",
            "error_type": type(exc).__name__,
            "error_message": str(exc)[:1000],
            "lookup_query": (
                f"{selected.get('strike_price')} "
                f"{'PE' if str(selected.get('instrument_type') or '').upper() == 'CE' else 'CE'}"
            ),
            "selected_instrument_key": selected.get("instrument_key"),
            "selected_trading_symbol": selected.get("trading_symbol"),
            "selected_expiry": selected.get("expiry"),
            "selected_underlying": selected.get("underlying_symbol"),
        }
    index = {
        "instrument_key": "NSE_INDEX|Nifty 50",
        "trading_symbol": "NIFTY 50",
        "name": "NIFTY 50",
        "underlying_key": "NSE_INDEX|Nifty 50",
    }
    instruments = {
        "selected_option": ("selected_option", selected),
        "opposite_option": ("opposite_option", opposite),
        "underlying_index": ("underlying_index", index),
    }
    with ThreadPoolExecutor(max_workers=3, thread_name_prefix="market-analysis") as pool:
        futures = {
            name: pool.submit(_market_analysis_instrument, name, instrument, row, metadata, request_id, historical)
            for name, instrument in instruments.values()
        }
        for name, future in futures.items():
            try:
                snapshot["instruments"][name] = future.result()
            except Exception as exc:
                log_safe_error(logger, f"Market analysis future {name}", exc, __file__)
                snapshot["instruments"][name] = {"status": "error", "error_type": type(exc).__name__}
    statuses = [v.get("status") for v in snapshot["instruments"].values()]
    snapshot["status"] = "success" if all(v == "success" for v in statuses) else ("partial" if any(v in {"success", "partial"} for v in statuses) else "error")
    snapshot["completed_at"] = current_ist().isoformat()
    logger.info("Market analysis completed request_id=%s status=%s instruments=%s", request_id, snapshot["status"], len(snapshot["instruments"]))
    return snapshot

def process_persisted_webhook(request_id):
    """Run all slow work after the HTTP acknowledgement has been returned."""
    jobs = webhook_jobs_collection()
    job = jobs.find_one({"request_id": request_id})
    if not job or job.get("status") in {"completed", "processing"}:
        return
    claimed = jobs.update_one(
        {"_id": job["_id"], "status": "queued"},
        {"$set": {"status": "processing", "started_at": current_ist().astimezone(timezone.utc)}},
    )
    if claimed.modified_count != 1:
        return

    metadata = job["metadata"]
    row = dict(job["row"])
    try:
        instrument_result = search_instrument_for_webhook(row, metadata)
        row.update(instrument_result)
        if row.get('status') == 'success' and row.get('instrument_key'):
            candle_context = dict(metadata)
            candle_context.update(row)
            # Candle/profile work and independent XM Edge calculation execute in parallel.
            with ThreadPoolExecutor(max_workers=2, thread_name_prefix='webhook-post-search') as pool:
                candle_future = pool.submit(fetch_candle_data_for_record, candle_context, False)
                xmedge_future = pool.submit(calculate_xmedge_with_retries, row, metadata, request_id)
                try:
                    row.update(candle_future.result())
                except Exception as exc:
                    log_safe_error(logger, 'Webhook candle processing', exc, __file__)
                    row.update({'candle_status': 'error', 'candle_error_code': type(exc).__name__})
                try:
                    row['xmedge_signal'] = xmedge_future.result()
                except Exception as exc:
                    log_safe_error(logger, 'XM Edge future', exc, __file__)
                    row['xmedge_signal'] = {'status': 'error', 'error_type': type(exc).__name__}
            try:
                row["market_analysis"] = build_market_analysis(row, metadata, request_id, historical=False)
            except Exception as exc:
                log_safe_error(logger, "Webhook three-instrument market analysis", exc, __file__)
                row["market_analysis"] = {"status": "error", "error_type": type(exc).__name__, "instruments": {}}
        else:
            row.update({'candle_status': 'skipped', 'candle_error_code': 'instrument_search_not_successful'})
            row['xmedge_signal'] = {'status': 'skipped', 'reason': 'instrument_search_not_successful'}
            row["market_analysis"] = {
                "status": "skipped",
                "requested_st_time": row.get("st_time"),
                "instruments": {
                    "selected_option": {"status": "skipped", "reason": "instrument_search_not_successful"},
                    "opposite_option": {"status": "skipped", "reason": "instrument_search_not_successful"},
                    "underlying_index": {"status": "skipped", "reason": "instrument_search_not_successful"},
                },
            }

        row.update(place_sandbox_order(metadata, row, request_id))
        completed_at = current_ist().astimezone(timezone.utc)
        row["processing_status"] = "completed"
        row["processed_at"] = completed_at

        raw_updates = {
            **row,
            "processing_status": "completed",
            "processed_at": completed_at,
        }
        search_fields = (
            "status", "query", "underlying_symbol", "instrument_key", "trading_symbol",
            "calc_option_ticker", "ticker_expiry_code", "ticker_validation_status",
            "name", "exchange", "expiry", "instrument_type", "strike_price", "lot_size",
            "underlying_key", "candle_status", "candle_timestamp", "requested_candle_timestamp",
            "selected_candle_timestamp", "candle_match_type", "candle_data", "calc_s1",
            "instrument_error_code", "candle_error_code", "volume_profile", "xmedge_signal", "market_analysis",
            "order_status", "order_tag", "order_error_code", "order_http_status", "order_response",
        )
        search_updates = {key: row[key] for key in search_fields if key in row}
        search_updates.update({"processing_status": "completed", "processed_at": completed_at})
        collection = daily_webhook_collection()
        collection.update_one(
            {"_id": job["received_date"]},
            {"$set": {
                **{f"raw_requests.$[rawItem].{key}": value for key, value in raw_updates.items()},
                **{f"instrument_searches.$[searchItem].{key}": value for key, value in search_updates.items()},
            }},
            array_filters=[
                {"rawItem.request_id": request_id},
                {"searchItem.request_id": request_id},
            ],
        )
        jobs.update_one(
            {"_id": job["_id"]},
            {"$set": {"status": "completed", "completed_at": completed_at, "result": {
                "instrument_status": row.get("status"),
                "candle_status": row.get("candle_status"),
                "order_status": row.get("order_status"),
            }}},
        )
        logger.info("Webhook background processing completed request_id=%s", request_id)
    except Exception as exc:
        failed_at = current_ist().astimezone(timezone.utc)
        log_safe_error(logger, "Webhook background processing", exc, __file__)
        jobs.update_one(
            {"_id": job["_id"]},
            {"$set": {"status": "error", "error_type": type(exc).__name__, "failed_at": failed_at}},
        )
        daily_webhook_collection().update_one(
            {"_id": job["received_date"], "raw_requests.request_id": request_id},
            {"$set": {
                "raw_requests.$.processing_status": "error",
                "raw_requests.$.processing_error": type(exc).__name__,
            }},
        )
        daily_webhook_collection().update_one(
            {"_id": job["received_date"], "instrument_searches.request_id": request_id},
            {"$set": {
                "instrument_searches.$.processing_status": "error",
                "instrument_searches.$.processing_error": type(exc).__name__,
            }},
        )


async def recover_queued_webhook_jobs():
    """Resume payloads durably queued before a previous process stopped."""
    try:
        pending = webhook_jobs_collection().find(
            {"status": "queued"}, {"request_id": 1}
        ).sort("created_at", 1)
        for job in pending:
            await asyncio.to_thread(process_persisted_webhook, job["request_id"])
    except Exception as exc:
        log_safe_error(logger, "Queued webhook recovery", exc, __file__)


@app.post("/webhook/tradingview")
async def receive_tradingview_webhook(request: Request, background_tasks: BackgroundTasks):
    request_id = str(uuid4())
    logger.info("TradingView webhook received request_id=%s path=%s", request_id, request.url.path)
    try:
        request_bytes = await request.body()
        payload = json.loads(request_bytes)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        record_api_failure(request, exc, "parse_request_json", 400, request_id)
        raise HTTPException(status_code=400, detail="Invalid JSON") from None
    except Exception as exc:
        record_api_failure(request, exc, "read_request_body", 400, request_id)
        raise HTTPException(status_code=400, detail="Unable to read request body") from None

    try:
        metadata, row, payload_format = normalize_webhook_payload(payload)
        idempotency_key = build_webhook_idempotency_key(metadata, row, payload)
    except (ValueError, TypeError) as exc:
        record_api_failure(request, exc, "validate_payload", 422, request_id)
        raise HTTPException(status_code=422, detail=str(exc)) from None

    try:
        accepted = persist_webhook_intake(
            request, payload, metadata, row, payload_format, idempotency_key
        )
    except Exception as exc:
        record_api_failure(request, exc, "persist_webhook_intake", 503, request_id)
        log_safe_error(logger, "TradingView intake persistence", exc, __file__)
        raise HTTPException(status_code=503, detail="Webhook storage unavailable; payload was not acknowledged") from None

    if not accepted["duplicate"]:
        background_tasks.add_task(process_persisted_webhook, accepted["request_id"])
    logger.info(
        "TradingView webhook acknowledged request_id=%s duplicate=%s idempotency_key=%s",
        accepted["request_id"], accepted["duplicate"], idempotency_key,
    )
    return JSONResponse(
        status_code=200,
        content={
            "status": "accepted",
            "message": "Payload persisted; processing queued",
            "request_id": accepted["request_id"],
            "duplicate": accepted["duplicate"],
            "processing_status": "queued" if not accepted["duplicate"] else "already_received",
        },
    )


@app.get("/health")
def health(request: Request):
    logger.info("Health check requested")
    try:
        db().command("ping")
        return {
            "status": "healthy",
            "mongodb": "connected",
            "database": settings.MONGO_DB_NAME,
            "collection": settings.MONGO_WEBHOOK_COLLECTION,
            "raw_payload_storage": settings.SAVE_RAW_WEBHOOK_DATA,
            "sandbox_orders_enabled": settings.SANDBOX_ORDERS_ENABLED,
        }
    except Exception as exc:
        record_api_failure(request, exc, "health_check", 503)
        log_safe_error(logger, "Health check", exc, __file__)
        raise HTTPException(status_code=503, detail="MongoDB unavailable") from None


@app.get("/", response_class=HTMLResponse)
def dashboard(
    request: Request,
    date: str | None = Query(default=None),
):
    collection = daily_webhook_collection()
    today = current_ist().date().isoformat()

    if date:
        selected_date = date
    elif collection.find_one({"_id": today}, {"_id": 1}) is not None:
        selected_date = today
    else:
        latest_nonempty = collection.find_one(
            {"raw_requests.0": {"$exists": True}},
            sort=[("received_date", DESCENDING)],
            projection={"_id": 1},
        )
        selected_date = latest_nonempty.get("_id") if latest_nonempty else today
 
    try:
        datetime.strptime(selected_date, "%Y-%m-%d")
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Invalid date format") from None

    daily_document = collection.find_one({"_id": selected_date}) or {}
    raw_requests = daily_document.get("raw_requests")
    webhook_requests = [item for item in raw_requests if isinstance(item, dict)] if isinstance(raw_requests, list) else []
    webhook_requests = sorted(
        webhook_requests,
        key=lambda item: _parse_sort_timestamp(item.get("received_at")),
        reverse=True,
    )

    dashboard_requests = []
    volume_profile_eligible = selected_date >= "2026-12-30"
    for stored_item in webhook_requests:
        display_item = dict(stored_item)
        if not volume_profile_eligible:
            display_item["volume_profile"] = None
        try:
            display_item["dashboard_json"] = json.dumps(
                stored_item,
                ensure_ascii=False,
                indent=2,
                default=str,
            )
        except (TypeError, ValueError) as exc:
            log_safe_error(logger, "Dashboard record JSON formatting", exc, __file__)
            display_item["dashboard_json"] = '{\n  "error": "Unable to format stored record for display"\n}'
        display_item["calc_s1_display"] = _format_calc_s1(stored_item.get("calc_s1"))
        dashboard_requests.append(display_item)

    p1_column = next(
        (
            key
            for item in webhook_requests
            for key in item
            if isinstance(key, str) and key.startswith("p1_1_25_") and key.endswith("_adv")
        ),
        None,
    )
    p1_column_label = (
        f"P1 (1-25) {p1_column[len('p1_1_25_'):-len('_adv')]} [ADV]"
        if p1_column
        else "P1 (1-25) [ADV]"
    )
    raw_storage_enabled = daily_document.get(
        "raw_payload_storage_enabled",
        settings.SAVE_RAW_WEBHOOK_DATA,
    )

    for item in dashboard_requests:
        val = item.get(p1_column) if p1_column else None
        item["p1_display_value"] = None if val == "" else val

    try:
        daily_orders_doc = order_placement_collection().find_one(
            {"_id": selected_date},
            {"orders": 1},
        ) or {}
        orders_list = daily_orders_doc.get("orders")
        orders_by_tag = {
            order.get("tag"): order
            for order in (orders_list if isinstance(orders_list, list) else [])
            if isinstance(order, dict) and order.get("tag")
        }
        for item in dashboard_requests:
            order = orders_by_tag.get(item.get("order_tag"))
            if isinstance(order, dict):
                item["order_status"] = order.get("status", item.get("order_status"))
                item["order_http_status"] = order.get("http_status", item.get("order_http_status"))
                item["order_response"] = order.get("response", item.get("order_response"))
                item["order_tag"] = order.get("tag", item.get("order_tag"))
                item["order_error_code"] = order.get("error_code", item.get("order_error_code"))
    except Exception as exc:
        log_safe_error(logger, "Dashboard daily order lookup", exc, __file__)

    for item in dashboard_requests:
        resp = item.get("order_response")
        if resp is None or resp == "":
            item["order_response_json"] = None
        else:
            try:
                item["order_response_json"] = json.dumps(resp, ensure_ascii=False, indent=2, default=str)
            except (TypeError, ValueError) as exc:
                log_safe_error(logger, "Dashboard order response JSON formatting", exc, __file__)
                item["order_response_json"] = '{"error":"Unable to format order response"}'

    logger.info(
        "Daily webhook dashboard viewed date=%s request_count=%s raw_saved=%s",
        selected_date,
        daily_document.get("request_count", 0),
        raw_storage_enabled,
    )

    return templates.TemplateResponse(
        request=request,
        name="dashboard.html",
        context={
            "active": "dashboard",
            "p1_column": p1_column,
            "p1_column_label": p1_column_label,
            "selected_date": selected_date,
            "volume_profile_cutoff_date": "2026-12-30",
            "volume_profile_eligible": selected_date >= "2026-12-30",
            "webhooks": dashboard_requests,
            "webhook_count": daily_document.get("request_count", 0),
            "total_rows": daily_document.get("total_rows_received", 0),
            "valid_json_count": daily_document.get("valid_json_count", 0),
            "invalid_json_count": daily_document.get("invalid_json_count", 0),
            "raw_storage_enabled": raw_storage_enabled,
            "daily_document_id": daily_document.get("_id"),
            "mongo_database": settings.MONGO_DB_NAME,
            "webhook_collection_name": settings.MONGO_WEBHOOK_COLLECTION,
            "api_errors_collection_name": settings.MONGO_API_ERRORS_COLLECTION,
        },
    )

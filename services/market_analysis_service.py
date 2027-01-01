"""Synchronized selected-option, opposite-option and index analysis service."""
import time
from concurrent.futures import ThreadPoolExecutor
import requests
from core.config import settings
from core.logger import get_logger, log_safe_error
from services.instrument_service import compact_selected_instrument, normalize_underlying
from services.candle_service import fetch_candle_data_for_record, _record_date_and_time, current_ist
from services.xmedge_signal_service import get_xmedge_signal_from_upstox

logger = get_logger(__file__)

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

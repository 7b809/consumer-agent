"""Instrument parsing, identity validation and provider search service."""
import requests
from core.config import settings
from core.logger import get_logger, log_safe_error

logger = get_logger(__file__)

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

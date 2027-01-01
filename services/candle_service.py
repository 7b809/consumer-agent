"""Exact 1-minute candle retrieval, validation and volume-profile service."""
import time
from datetime import datetime
from zoneinfo import ZoneInfo
import upstox_client
from core.config import settings
from core.logger import get_logger, log_safe_error

logger = get_logger(__file__)
IST = ZoneInfo("Asia/Kolkata")


def current_ist():
    return datetime.now(IST)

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

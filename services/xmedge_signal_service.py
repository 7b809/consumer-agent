from __future__ import annotations

from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import upstox_client

from core.logger import get_logger

logger = get_logger(__file__)

IST = ZoneInfo("Asia/Kolkata")


@dataclass
class TradeEdgeConfig:
    # Strategy & filters (matching Pine defaults)
    strategy: str = "Normal"
    sensitivity: float = 5.0
    cons_signals_filter: bool = False
    strong_signals_only: bool = False
    high_vol_signals: bool = False
    signals_trend_cloud: bool = False
    period_trend_cloud: str = "New"

    # Risk management
    sl_mode: str = "ATR + Swing Buffer"
    sl_atr_len: int = 14
    sl_atr_mult: float = 2.8
    sl_swing_lookback: int = 8
    sl_swing_pad_mult: float = 0.5
    sl_st_pad_mult: float = 0.5
    tp_use_fixed_risk: bool = False
    tp_base_atr_mult: float = 2.2

    # Buy-only Shift Entry -> SL
    shift_buy_entry_to_sl: bool = True
    recalc_sl_atr_mult: float = 1.5
    recalc_use_base_risk: bool = True

    # Trailing SL & Targets
    enable_trailing_sl: bool = False
    use_perc_sl: bool = False
    perc_trailing_sl: float = 1.0
    use_tp1: bool = True
    mult_tp1: float = 1.0
    use_tp2: bool = True
    mult_tp2: float = 2.0
    use_tp3: bool = True
    mult_tp3: float = 3.0
    tsl_labels: bool = True

    # EMA + ATR trend
    show_ema: bool = True
    ema_length: int = 200
    atr_length: int = 200
    atr_mult: float = 2.0

    # Metadata
    strategy_tag: str = "XM_TRADEEDGE_PRO"
    timeframe_label: str = "1"
    mintick: float = 0.05


def _parse_candles_to_df(candles: Optional[List[List[Any]]]) -> pd.DataFrame:
    if not candles:
        return pd.DataFrame(columns=["timestamp", "open", "high", "low", "close", "volume", "oi"])

    rows = []
    for c in candles:
        if len(c) < 6:
            continue
        ts_raw = c[0]
        if isinstance(ts_raw, (int, float)):
            ts = pd.to_datetime(ts_raw, unit="ms" if ts_raw > 1e12 else "s", utc=True).tz_convert(IST)
        else:
            ts = pd.to_datetime(ts_raw)
            if ts.tzinfo is None:
                ts = ts.tz_localize(IST)
            else:
                ts = ts.tz_convert(IST)
        rows.append(
            {
                "timestamp": ts,
                "open": float(c[1]),
                "high": float(c[2]),
                "low": float(c[3]),
                "close": float(c[4]),
                "volume": float(c[5]),
                "oi": float(c[6]) if len(c) > 6 and c[6] is not None else 0.0,
            }
        )
    if not rows:
        return pd.DataFrame(columns=["timestamp", "open", "high", "low", "close", "volume", "oi"])
    return pd.DataFrame(rows)


def _extract_candles(response: Any) -> List[List[Any]]:
    if response is None:
        return []
    data = getattr(response, "data", None)
    if data is None and isinstance(response, dict):
        data = response.get("data")
    candles = getattr(data, "candles", None)
    if candles is None and isinstance(data, dict):
        candles = data.get("candles")
    return candles or []


def fetch_candles_batched(api_instance, instrument_key, unit='minutes', interval='1', lookback_days=21, batch_days=7, end_date=None, include_intraday=True):
    """Fetch independent historical windows concurrently, including live intraday data."""
    now_ist = datetime.now(IST)
    end_d = end_date or now_ist.date()
    start_d = end_d - timedelta(days=max(lookback_days - 1, 0))
    ranges = []
    cursor = start_d
    while cursor <= end_d:
        last = min(cursor + timedelta(days=batch_days - 1), end_d)
        ranges.append((cursor, last))
        cursor = last + timedelta(days=1)
    def fetch_range(bounds):
        first, last = bounds
        response = api_instance.get_historical_candle_data1(instrument_key, unit, interval, last.isoformat(), first.isoformat())
        return _parse_candles_to_df(_extract_candles(response))
    frames = []
    batch_errors = []
    workers = max(1, min(8, len(ranges) + int(include_intraday and end_d == now_ist.date())))
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix='xmedge-candles') as pool:
        futures = {pool.submit(fetch_range, bounds): bounds for bounds in ranges}
        intraday_future = None
        if include_intraday and end_d == now_ist.date():
            intraday_future = pool.submit(lambda: _parse_candles_to_df(_extract_candles(api_instance.get_intra_day_candle_data(instrument_key, unit, interval))))
        for future in as_completed(futures):
            first, last = futures[future]
            try:
                frame = future.result()
                if not frame.empty: frames.append(frame)
                logger.info('XM Edge history batch %s..%s candles=%s', first, last, len(frame))
            except Exception as exc:
                batch_errors.append((first, last, type(exc).__name__))
                logger.warning('XM Edge history batch failed %s..%s type=%s', first, last, type(exc).__name__)
        if intraday_future is not None:
            try:
                frame = intraday_future.result()
                if not frame.empty: frames.append(frame)
                logger.info('XM Edge intraday candles=%s', len(frame))
            except Exception as exc:
                batch_errors.append(('intraday', 'intraday', type(exc).__name__))
                logger.warning('XM Edge intraday fetch failed type=%s', type(exc).__name__)
    if batch_errors:
        raise RuntimeError('One or more XM Edge candle requests failed; calculation will be retried')
    if not frames:
        return pd.DataFrame(columns=['timestamp', 'open', 'high', 'low', 'close', 'volume', 'oi'])
    return pd.concat(frames, ignore_index=True).drop_duplicates(subset=['timestamp'], keep='last').sort_values('timestamp').reset_index(drop=True)

# --- Pine-equivalent indicator helpers ---
def _rma(series: pd.Series, length: int) -> pd.Series:
    return series.ewm(alpha=1.0 / length, adjust=False).mean()


def _ema(series: pd.Series, length: int) -> pd.Series:
    return series.ewm(span=length, adjust=False).mean()


def _wma(series: pd.Series, length: int) -> pd.Series:
    weights = np.arange(1, length + 1, dtype=float)
    return series.rolling(length).apply(lambda x: np.dot(x, weights) / weights.sum(), raw=True)


def _hma(series: pd.Series, length: int) -> pd.Series:
    half = max(int(length / 2), 1)
    sqrt_len = max(int(np.sqrt(length)), 1)
    return _wma(2.0 * _wma(series, half) - _wma(series, length), sqrt_len)


def _true_range(df: pd.DataFrame) -> pd.Series:
    prev_close = df["close"].shift(1)
    tr = pd.concat(
        [
            df["high"] - df["low"],
            (df["high"] - prev_close).abs(),
            (df["low"] - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)
    return tr


def _atr(df: pd.DataFrame, length: int) -> pd.Series:
    return _rma(_true_range(df), length)


def _rsi(close: pd.Series, length: int = 14) -> pd.Series:
    delta = close.diff()
    gain = delta.clip(lower=0.0)
    loss = (-delta.clip(upper=0.0)).abs()
    avg_gain = _rma(gain, length)
    avg_loss = _rma(loss, length)
    rs = avg_gain / avg_loss.replace(0.0, np.nan)
    return 100.0 - (100.0 / (1.0 + rs))


def _macd_hist(close: pd.Series, fast: int = 12, slow: int = 26, signal: int = 9) -> pd.Series:
    macd_line = _ema(close, fast) - _ema(close, slow)
    sig_line = _ema(macd_line, signal)
    return macd_line - sig_line


def _adx(df: pd.DataFrame, length: int = 14) -> pd.Series:
    up = df["high"].diff()
    down = -df["low"].diff()
    plus_dm = pd.Series(np.where((up > down) & (up > 0), up, 0.0), index=df.index)
    minus_dm = pd.Series(np.where((down > up) & (down > 0), down, 0.0), index=df.index)
    atr_v = _atr(df, length).replace(0.0, np.nan)
    plus_di = 100.0 * _rma(plus_dm, length) / atr_v
    minus_di = 100.0 * _rma(minus_dm, length) / atr_v
    dx = 100.0 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0.0, np.nan)
    return _rma(dx, length)


def _supertrend(src: pd.Series, atr_v: pd.Series, factor: float) -> pd.Series:
    n = len(src)
    # Pandas may expose read-only NumPy views here. Supertrend updates the
    # final upper/lower bands in place, so explicitly allocate writable arrays.
    ub = (src + factor * atr_v).to_numpy(dtype=float, copy=True)
    lb = (src - factor * atr_v).to_numpy(dtype=float, copy=True)
    close = src.to_numpy(dtype=float, copy=True)
    st = np.full(n, np.nan, dtype=float)
    direction = 1

    for i in range(n):
        if i > 0:
            if not (lb[i] > lb[i - 1] or close[i - 1] < lb[i - 1]):
                lb[i] = lb[i - 1]
            if not (ub[i] < ub[i - 1] or close[i - 1] > ub[i - 1]):
                ub[i] = ub[i - 1]
            prev_st = st[i - 1]
            if prev_st == ub[i - 1]:
                direction = 1 if close[i] > ub[i] else -1
            else:
                direction = -1 if close[i] < lb[i] else 1
        st[i] = lb[i] if direction == 1 else ub[i]
    return pd.Series(st, index=src.index)


def _dchannel(close: pd.Series, high: pd.Series, low: pd.Series, length: int = 30) -> pd.Series:
    hh = high.rolling(length).max()
    ll = low.rolling(length).min()
    out = np.zeros(len(close), dtype=int)
    for i in range(len(close)):
        prev = out[i - 1] if i > 0 else 0
        if i > 0 and pd.notna(hh.iloc[i - 1]) and close.iloc[i] > hh.iloc[i - 1]:
            out[i] = 1
        elif i > 0 and pd.notna(ll.iloc[i - 1]) and close.iloc[i] < ll.iloc[i - 1]:
            out[i] = -1
        else:
            out[i] = prev
    return pd.Series(out, index=close.index)


def _round_mintick(val: Optional[float], mintick: float) -> Optional[float]:
    if val is None or np.isnan(val) or np.isinf(val):
        return None
    if mintick <= 0:
        return round(float(val), 2)
    return round(round(float(val) / mintick) * mintick, 6)


def compute_xmedge_signal(
    df: pd.DataFrame,
    instrument_key: str,
    target_datetime: Optional[str | datetime] = None,
    config: Optional[TradeEdgeConfig] = None,
) -> Dict[str, Any]:
    """
    Evaluates XM-TradeEdgePro logic on candle DataFrame and returns the compact
    signal payload for the latest signal at or before target_datetime.
    """
    cfg = config or TradeEdgeConfig()
    if df.empty:
        return {"error": "No candle data available", "instrument_key": instrument_key}

    work = df.sort_values("timestamp").reset_index(drop=True).copy()

    if target_datetime is not None:
        target_ts = pd.to_datetime(target_datetime) if isinstance(target_datetime, str) else pd.Timestamp(target_datetime)
        if target_ts.tzinfo is None:
            target_ts = target_ts.tz_localize(IST)
        else:
            target_ts = target_ts.tz_convert(IST)
        work = work[work["timestamp"] <= target_ts].reset_index(drop=True)

    if work.empty:
        return {
            "error": "No candles found at or before target_datetime",
            "instrument_key": instrument_key,
            "target_datetime": str(target_datetime),
        }

    close = work["close"]
    high = work["high"]
    low = work["low"]
    volume = work["volume"]
    ohlc4 = (work["open"] + high + low + close) / 4.0

    # Core indicators
    rsi = _rsi(close, 14)
    ema150 = _ema(close, 150)
    ema250 = _ema(close, 250)
    hma55 = _hma(close, 55)
    macd = _macd_hist(close, 12, 26, 9)
    adx = _adx(work, 14)

    atr10 = _atr(work, 10)
    st_val = _supertrend(ohlc4, atr10, cfg.sensitivity)
    maintrend = _dchannel(close, high, low, 30)

    trend_cloud_factor = 7.0 if cfg.period_trend_cloud == "Long term" else 4.0
    trend_cloud = _supertrend(ohlc4, atr10, trend_cloud_factor)

    ema_vol_25 = _ema(volume, 25)
    ema_vol_26 = _ema(volume, 26).replace(0.0, np.nan)
    vol_filter = ((ema_vol_25 - ema_vol_26) / ema_vol_26) > 0

    prev_close = close.shift(1)
    prev_st = st_val.shift(1)
    crossover_st = ((prev_close <= prev_st) & (close > st_val)).fillna(False)
    crossunder_st = ((prev_close >= prev_st) & (close < st_val)).fillna(False)

    prev_cross_bull = crossover_st.shift(1, fill_value=False).astype(bool)
    prev_cross_bear = crossunder_st.shift(1, fill_value=False).astype(bool)
    prev_maintrend = maintrend.shift(1).fillna(0)

    conf_bull = (
        (crossover_st | (prev_cross_bull & (prev_maintrend < 0)))
        & (macd > 0)
        & (macd > macd.shift(1))
        & (ema150 > ema250)
        & (hma55 > hma55.shift(2))
        & (maintrend > 0)
    ).fillna(False)
    conf_bear = (
        (crossunder_st | (prev_cross_bear & (prev_maintrend > 0)))
        & (macd < 0)
        & (macd < macd.shift(1))
        & (ema150 < ema250)
        & (hma55 < hma55.shift(2))
        & (maintrend < 0)
    ).fillna(False)

    bull = (
        (crossover_st if cfg.strategy == "Normal" else (conf_bull & ~conf_bull.shift(1, fill_value=False).astype(bool)))
        & (not cfg.strong_signals_only or (close > _ema(close, 200)))
        & (not cfg.cons_signals_filter or (adx > 20))
        & (not cfg.high_vol_signals or vol_filter.fillna(False))
        & (
            not cfg.signals_trend_cloud
            or ((ema150 > ema250) if cfg.period_trend_cloud == "New" else (close > trend_cloud))
        )
    )
    bear = (
        (crossunder_st if cfg.strategy == "Normal" else (conf_bear & ~conf_bear.shift(1, fill_value=False).astype(bool)))
        & (not cfg.strong_signals_only or (close < _ema(close, 200)))
        & (not cfg.cons_signals_filter or (adx > 20))
        & (not cfg.high_vol_signals or vol_filter.fillna(False))
        & (
            not cfg.signals_trend_cloud
            or ((ema150 < ema250) if cfg.period_trend_cloud == "New" else (close < trend_cloud))
        )
    )

    # EMA + ATR trend state
    ema_trend = _ema(close, cfg.ema_length)
    atr_trend = _atr(work, cfg.atr_length) * cfg.atr_mult
    trend_state = np.zeros(len(work), dtype=int)
    atr_band_trend = np.full(len(work), np.nan, dtype=float)

    for i in range(len(work)):
        if i == 0:
            band = ema_trend.iloc[i] - atr_trend.iloc[i] if close.iloc[i] > ema_trend.iloc[i] else ema_trend.iloc[i] + atr_trend.iloc[i]
            state = 1 if close.iloc[i] > ema_trend.iloc[i] else -1
        else:
            prev_state = trend_state[i - 1]
            if prev_state == 1:
                band = ema_trend.iloc[i] - atr_trend.iloc[i]
                state = -1 if close.iloc[i] < band else 1
            else:
                band = ema_trend.iloc[i] + atr_trend.iloc[i]
                state = 1 if close.iloc[i] > band else -1
        trend_state[i] = state
        atr_band_trend[i] = band

    bull_trend = trend_state == 1

    # Risk / SL / TP calculations
    atr_sl = _atr(work, cfg.sl_atr_len)
    swing_low = low.rolling(cfg.sl_swing_lookback, min_periods=1).min()
    swing_high = high.rolling(cfg.sl_swing_lookback, min_periods=1).max()

    signal_seq = 0
    last_signal_payload: Optional[Dict[str, Any]] = None
    last_raw_bull_sl = np.nan
    ticker = instrument_key.split("|")[-1]

    for i in range(len(work)):
        is_bull = bool(bull.iloc[i])
        is_bear = bool(bear.iloc[i])
        if not (is_bull or is_bear):
            continue

        signal_seq += 1
        ts: pd.Timestamp = work["timestamp"].iloc[i]
        c_px = float(close.iloc[i])
        l_px = float(low.iloc[i])
        h_px = float(high.iloc[i])
        atr_v = float(atr_sl.iloc[i]) if pd.notna(atr_sl.iloc[i]) else 0.0
        st_v = float(st_val.iloc[i]) if pd.notna(st_val.iloc[i]) else c_px

        if is_bull:
            is_strong_buy = bool(bull_trend[i])
            is_standard_buy = not is_strong_buy

            if cfg.sl_mode == "ATR Band Only":
                raw_bull_stop = l_px - cfg.sl_atr_mult * atr_v
            elif cfg.sl_mode == "SuperTrend Anchored":
                raw_bull_stop = min(l_px - cfg.sl_atr_mult * atr_v, st_v - cfg.sl_st_pad_mult * atr_v)
            else:
                raw_bull_stop = min(l_px - cfg.sl_atr_mult * atr_v, float(swing_low.iloc[i]) - cfg.sl_swing_pad_mult * atr_v)

            apply_shift = cfg.shift_buy_entry_to_sl and is_standard_buy
            shifted_entry = raw_bull_stop if apply_shift else c_px
            recalc_sl = shifted_entry - cfg.recalc_sl_atr_mult * atr_v

            base_risk = (cfg.tp_base_atr_mult * atr_v) if cfg.tp_use_fixed_risk else max(abs(c_px - raw_bull_stop), cfg.mintick)
            recalc_risk = base_risk if cfg.recalc_use_base_risk else max(abs(shifted_entry - recalc_sl), cfg.mintick)

            if apply_shift:
                entry_y = shifted_entry
                stop_y = recalc_sl
                tp1_y = shifted_entry + recalc_risk * cfg.mult_tp1 if cfg.use_tp1 else np.nan
                tp2_y = shifted_entry + recalc_risk * cfg.mult_tp2 if cfg.use_tp2 else np.nan
                tp3_y = shifted_entry + recalc_risk * cfg.mult_tp3 if cfg.use_tp3 else np.nan
                sig_type = "BUY_SHIFTED"
                side = "LONG"
            else:
                entry_y = c_px
                stop_y = raw_bull_stop
                tp1_y = c_px + base_risk * cfg.mult_tp1 if cfg.use_tp1 else np.nan
                tp2_y = c_px + base_risk * cfg.mult_tp2 if cfg.use_tp2 else np.nan
                tp3_y = c_px + base_risk * cfg.mult_tp3 if cfg.use_tp3 else np.nan
                sig_type = "STRONG_BUY" if is_strong_buy else "BUY"
                side = "LONG"

            last_raw_bull_sl = raw_bull_stop
            shifted_flag = apply_shift

        else:
            side = "SHORT"
            sig_type = "STRONG_SELL" if bool(trend_state[i] == -1) else "SELL"

            if cfg.sl_mode == "ATR Band Only":
                raw_bear_stop = h_px + cfg.sl_atr_mult * atr_v
            elif cfg.sl_mode == "SuperTrend Anchored":
                raw_bear_stop = max(h_px + cfg.sl_atr_mult * atr_v, st_v + cfg.sl_st_pad_mult * atr_v)
            else:
                raw_bear_stop = max(h_px + cfg.sl_atr_mult * atr_v, float(swing_high.iloc[i]) + cfg.sl_swing_pad_mult * atr_v)

            risk_unit = (
                (cfg.tp_base_atr_mult * atr_v)
                if cfg.tp_use_fixed_risk
                else max(abs(c_px - last_raw_bull_sl) if np.isfinite(last_raw_bull_sl) else atr_v * cfg.sl_atr_mult, cfg.mintick)
            )
            entry_y = c_px
            stop_y = raw_bear_stop
            tp1_y = entry_y - risk_unit * cfg.mult_tp1 if cfg.use_tp1 else np.nan
            tp2_y = entry_y - risk_unit * cfg.mult_tp2 if cfg.use_tp2 else np.nan
            tp3_y = entry_y - risk_unit * cfg.mult_tp3 if cfg.use_tp3 else np.nan
            shifted_flag = False

        ts_ist_24 = ts.strftime("%Y-%m-%d %H:%M:%S IST")
        ts_tag = ts.strftime("%Y%m%d_%H%M%S_IST")
        trade_id = f"#{signal_seq}_{ticker}_{cfg.timeframe_label}_{side}_{ts_tag}"

        last_signal_payload = {
            "trade_id": trade_id,
            "instrument_key": instrument_key,
            "signal_type": sig_type,
            "side": side,
            "timestamp_ist": ts_ist_24,
            "entry": _round_mintick(entry_y, cfg.mintick),
            "stoploss": _round_mintick(stop_y, cfg.mintick),
            "tp1": _round_mintick(tp1_y, cfg.mintick),
            "tp2": _round_mintick(tp2_y, cfg.mintick),
            "tp3": _round_mintick(tp3_y, cfg.mintick),
            "shifted": shifted_flag,
            "trend_state": "BULLISH" if bull_trend[i] else "BEARISH",
            "rsi": round(float(rsi.iloc[i]), 1) if pd.notna(rsi.iloc[i]) else None,
        }

    if last_signal_payload is None:
        return {
            "instrument_key": instrument_key,
            "signal_type": None,
            "timestamp_ist": work["timestamp"].iloc[-1].strftime("%Y-%m-%d %H:%M:%S IST"),
        }

    return last_signal_payload


def get_xmedge_signal_from_upstox(
    instrument_key: str,
    target_datetime: Optional[str | datetime] = None,
    unit: str = "minutes",
    interval: str = "1",
    lookback_days: int = 21,
    batch_days: int = 7,
    config: Optional[TradeEdgeConfig] = None,
) -> Dict[str, Any]:
    """
    Main entry point:
    - If target_datetime is None -> latest signal from current data (including intraday).
    - If target_datetime is provided -> last signal at or before target_datetime.
    """
    configuration = upstox_client.Configuration()
    from core.config import settings
    configuration.access_token = settings.UPSTOX_ACCESS_TOKEN
    api_client = upstox_client.ApiClient(configuration)
    api_instance = upstox_client.HistoryV3Api(api_client)

    end_date: Optional[date] = None
    if target_datetime is not None:
        dt = pd.to_datetime(target_datetime)
        if dt.tzinfo is None:
            dt = dt.tz_localize(IST)
        else:
            dt = dt.tz_convert(IST)
        end_date = dt.date()

    df = fetch_candles_batched(
        api_instance=api_instance,
        instrument_key=instrument_key,
        unit=unit,
        interval=interval,
        lookback_days=lookback_days,
        batch_days=batch_days,
        end_date=end_date,
        include_intraday=(target_datetime is None or end_date == datetime.now(IST).date()),
    )

    cfg = config or TradeEdgeConfig(timeframe_label=interval)
    return compute_xmedge_signal(
        df=df,
        instrument_key=instrument_key,
        target_datetime=target_datetime,
        config=cfg,
    )


if __name__ == "__main__":
    import json

    INSTRUMENT_KEY = "NSE_FO|43995"
    latest_sig = get_xmedge_signal_from_upstox(
        instrument_key=INSTRUMENT_KEY,
        target_datetime="2026-12-31 10:52:00",
        unit="minutes",
        interval="1",
        lookback_days=21,
        batch_days=7,
    )
    print(json.dumps(latest_sig, indent=2))
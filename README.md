# Agent C1 — TradingView Payload Collector

Agent C1 is a FastAPI ingestion service. It accepts TradingView webhook requests and appends each accepted one-row signal to a single MongoDB document for each received IST date. It does not perform signal processing, filtering, aggregation of signal rows, or trading decisions.

## Webhook endpoint

- Method: `POST`
- Path: `/webhook/tradingview`
- Content-Type: `application/json`
- Authentication: none

Example Pine Script alert URL:

```
https://YOUR-RAILWAY-DOMAIN/webhook/tradingview
```

## Current Pine Script payload contract

The current **Supertrend Pair Monitor + Webhook** sends one row per HTTP request. The envelope contains a `metadata` object and a single `row` object:

```json
{
  "metadata": {
    "date": "2026-12-28",
    "session_ymd": 20261228,
    "indicator_title": "Supertrend Pair Monitor + Webhook",
    "source": "TV_ST_SAME_TIME_V6",
    "symbol": "NSE:NIFTY",
    "timeframe": "1",
    "valid_rule": "BUY Only"
  },
  "row": {
    "index": 1,
    "p1_1_25_20261228_adv": "26100",
    "calc_strike": "26100_CE",
    "calc_price_s1": 245.50,
    "pair": "CE_BUY+PE_SELL",
    "pair_tag": null,
    "spot": 26120.50,
    "st_time": "09:25:00",
    "xm_signal": "BUY / 09:25:00",
    "xm_signal_action": "BUY",
    "xm_signal_time": "09:25:00",
    "xm_opp_leg": "SELL@P26100",
    "valid": "valid",
    "is_valid": true
  }
}
```

The values above illustrate the contract; actual values are supplied by TradingView. The backend does not hardcode the date-dependent `p1_1_25_YYYYMMDD_adv` key or enforce a fixed row-field list. It accepts additional row fields and preserves explicit JSON `null` values, including nullable calculated values and pair tags.

### Row-wise dispatch

- `webhookAllRows=false`: Pine sends only the newly stored row.
- `webhookAllRows=true`: Pine sends each stored row as an individual alert/request.
- Both modes are supported because every request contains exactly one `row` object.

## Legacy payload compatibility

The backend continues to accept the previous format with exactly one object in a `rows` array:

```json
{
  "source": "TV_ST_SAME_TIME_V6",
  "symbol": "NSE:NIFTY",
  "timeframe": "1",
  "session_ymd": 20261228,
  "row_count": 1,
  "rows": [
    {
      "row_id": 1,
      "signal": "BUY",
      "entry_price": 245.50
    }
  ]
}
```

The new format is identified as `metadata_row_v1`; the legacy format is identified as `legacy_rows_v1`. Requests containing multiple rows are rejected: send one row per webhook request.

## Daily append storage

Database: configured by `MONGO_DB_NAME` (default: `agent_c1`).

Collection: configured by `MONGO_WEBHOOK_COLLECTION` (default: `tradingview_webhook_daily`).

The document `_id` is the received date in IST format (`YYYY-MM-DD`). Every webhook received on that date updates the same document using an atomic MongoDB append:

- `request_count`, `valid_json_count`, `invalid_json_count`, `invalid_row_count`, and `total_rows_received` track accepted and rejected requests.
- `last_received_at` and `last_received_at_ist` are updated.
- Accepted request metadata and row fields are flattened into one record in `raw_requests`. Metadata is merged first and row fields second, so row values take precedence in the unlikely event of a key collision.
- The record also includes request ID, UTC/IST receive timestamps, HTTP method/path, content type, parse status, and payload format.
- Dynamic row keys and explicit null values are retained. The original HTTP request body is not stored.
- Invalid JSON and invalid schema requests are counted and recorded in the configured API errors collection without storing request bodies.

The daily document structure, collection configuration, historical records, and existing counters remain unchanged.

### Raw payload storage flag

Set this environment variable:

```env
SAVE_RAW_WEBHOOK_DATA=true
```

- `true` (default): append each accepted flattened request record to the daily document's `raw_requests` array.
- `false`: keep the daily document and its counters, but do not save individual request records or signal payloads.

Restart/redeploy the service after changing the environment variable.

## Validation, exception handling, and logging

- Invalid JSON returns HTTP 400 and increments the invalid JSON counter.
- A non-object payload, missing/wrongly typed metadata or row, or invalid legacy rows structure returns HTTP 422 and increments the invalid row counter.
- MongoDB persistence failures return HTTP 503; the request is not reported as successfully stored.
- API failure records are best-effort and include processing stage, status, exception type, timestamps, method/path, and request ID when available. Exception messages, credentials, and request bodies are deliberately excluded.
- Application logs include request IDs and processing stages. Sensitive request contents are not logged.

## Dashboard and health

- `/` — displays daily counters and the new metadata/signal fields, while retaining the expandable complete flattened record. Legacy records remain readable.
- `/health` — checks MongoDB connectivity and reports the configured database, collection, and raw-storage setting.

## Environment

Required/configurable:

- `MONGO_URL`
- `MONGO_DB_NAME` (defaults to `agent_c1`)
- `MONGO_WEBHOOK_COLLECTION` (defaults to `tradingview_webhook_daily`)
- `MONGO_API_ERRORS_COLLECTION` (defaults to `api_processing_errors_daily`)
- `SAVE_RAW_WEBHOOK_DATA` (defaults to `true`)

## Run

```bash
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000
```

## Historical data and collection configuration

Existing daily documents and historical records are left untouched. The application does not rewrite or delete prior records. Set `MONGO_WEBHOOK_COLLECTION` and `MONGO_API_ERRORS_COLLECTION` in the deployment environment (Railway Variables) to select the collections; no collection names need to be edited in Python source. The `.env.example` file lists the supported variable names and defaults.


## Backfill instrument search for historical webhook records

The script `scripts/backfill_instrument_search.py` adds an `instrument_search`
object to each existing entry in `raw_requests` that does not already have one.
It reads the original `calc_strike` and `symbol`, calls the configured Upstox
instrument search API, selects the first result matching the underlying index,
and updates only that array element. All other fields and daily documents remain
unchanged.

Run a dry-run first (no API calls and no database writes):

```bash
python scripts/backfill_instrument_search.py
```

Apply to all historical daily documents:

```bash
python scripts/backfill_instrument_search.py --apply
```

Limit to one IST date:

```bash
python scripts/backfill_instrument_search.py --date 2026-12-29 --apply
```

Existing successful and `not_found` results are skipped. Records with status
`error` are also skipped by default; use `--retry-errors` to retry them.
Records missing `symbol` or `calc_strike` are skipped and reported. The script
requires the same MongoDB and instrument-search environment variables as the app.


## Compact instrument search records

Successful instrument searches store only these fields under
`instrument_search.selected_instrument`:

- `instrument_key`
- `trading_symbol`
- `name`
- `exchange`
- `expiry`
- `instrument_type`
- `strike_price`
- `lot_size`
- `underlying_key`

The exchange token and other unneeded API response fields are not persisted.
The search envelope still includes `status`, `query`, and
`underlying_symbol`.

### Compact existing historical records

The migration script compacts existing results in both `raw_requests` and
`instrument_searches`. It does not call the instrument search API.

Dry-run first:

```bash
python scripts/compact_instrument_search.py
```

Apply the migration:

```bash
python scripts/compact_instrument_search.py --apply
```

To process one daily document:

```bash
python scripts/compact_instrument_search.py --date 2026-12-29 --apply
```

The migration changes only each existing
`instrument_search.selected_instrument` object. Other webhook fields,
search status/query metadata, counters, and daily document data are preserved.

## Option candle enrichment and S1

After instrument search succeeds, the webhook handler uses the selected option
`instrument_key` (not the underlying index key) to fetch its 1-minute candle.

Live webhook processing calls Upstox History V3 intraday candles:

```python
HistoryV3Api().get_intra_day_candle_data(instrument_key, "minutes", "1")
```

It matches the candle timestamp exactly against the webhook `date` and
`st_time` in the Asia/Kolkata timezone. It never substitutes a previous, nearest,
or later candle. For today's live candle, processing waits until the requested
minute has ended plus a configurable feed-publication grace period (default 10
seconds). It then requests the exact timestamp and retries at a configurable
interval (default 5 seconds) until the retry timeout (default 60 seconds).
If the exact valid candle is still unavailable, the candle is marked
`not_found`, and candle-dependent S1 and volume-profile calculations are skipped.
Historical backfill checks the exact timestamp without the live wait/retry window.

Configure these values in the application environment:

```env
CANDLE_COMPLETION_GRACE_SECONDS=10
CANDLE_FETCH_RETRY_INTERVAL_SECONDS=5
CANDLE_FETCH_RETRY_TIMEOUT_SECONDS=60
```

For example, a required 12:10:00 IST candle is first requested at 12:11:10 IST.
The selected option, opposite option, and NIFTY 50 market-analysis instruments
all use this same exact-candle completion and retry policy.

When an exact valid OHLC candle is found, the record stores:

- `candle_status`: `success`, `not_found`, `error`, or `skipped`
- `candle_timestamp`: matched IST timestamp
- `candle_data`: one string, for example `O:76.00 H:76.00 L:68.15 C:75.20`
- `calc_s1`: S1 rounded to two decimal places

Calculation:

```
P = (High + Low + Close) / 3
S1 = (2 * P) - High
```

Instrument search fields are flattened into the webhook record root:
`status`, `query`, `underlying_symbol`, `instrument_key`,
`trading_symbol`, `name`, `exchange`, `expiry`, `instrument_type`,
`strike_price`, `lot_size`, and `underlying_key`. New records do not use
an `instrument_search` or `selected_instrument` wrapper.

### Upstox configuration

Set the Upstox access token in the application environment (Railway Variables
for deployment, or local `.env`):


The Upstox Python SDK is installed through `requirements.txt`. Candle retrieval
is best-effort: instrument and webhook data are still saved if candle lookup
fails or the exact candle is unavailable. The failure is represented by
`candle_status` and `candle_error_code`.

### Historical candle backfill

For previously stored webhook records, run the historical backfill. It uses
Upstox Historical Candle V3 for the same option instrument and exact date/time,
then applies the same OHLC formatting and S1 formula as live mode. For the current IST date, the script automatically uses Upstox Intraday Candle V3; for earlier dates, it uses Historical Candle V3 with an inclusive single-day date range.

Dry-run:

```bash
python -m scripts.backfill_option_candles
```

Apply:

```bash
python -m scripts.backfill_option_candles --apply
```

Limit to one day:

```bash
python -m scripts.backfill_option_candles --date 2026-12-29 --apply
```

Retry records whose candle status is `error` or `not_found`:

```bash
python -m scripts.backfill_option_candles --apply --retry-failed
```

The script migrates legacy nested instrument search results to root-level fields,
adds historical candle fields, and removes only the legacy
`instrument_search` wrapper. All other webhook fields and daily document data
are preserved.

## Three-instrument market analysis

Every successfully resolved webhook now stores a root-level `market_analysis`
snapshot evaluated at the webhook's original `st_time`. The snapshot includes:

- `selected_option`: the resolved CE or PE option from the webhook.
- `opposite_option`: the same underlying, expiry and strike with the opposite CE/PE side.
- `underlying_index`: `NSE_INDEX|Nifty 50` (NIFTY 50).

Each instrument stores its Upstox instrument key and trading symbol, candle OHLC
and requested/selected timestamps, candle match status, fixed-range Volume
Profile (POC, VAH, VAL and calculation details), and an independent
XM-TradeEdgePro signal with its signal timestamp. All three use the same
calculation settings: XM Edge 21-day lookback with 7-day batches, and Volume
Profile 100 bars, 24 rows, 70% value area. The existing TradingView `xm_signal`
and Sandbox order fields remain separate and unchanged.

The dashboard provides expandable Market Analysis details for each of the
three instruments, including candle, Volume Profile and XM-TradeEdgePro data.

### Historical market analysis backfill

The existing resumable `scripts/backfill_xmedge_signals.py` script also
backfills the three-instrument `market_analysis` object for historical webhook
records. It uses each record's original date and ST time, updates existing
array entries in place, and does not append duplicate records.

Dry-run (default; no database writes):

```bash
python -m scripts.backfill_xmedge_signals --start-date 2026-12-30 --end-date 2027-01-01
```

Apply:

```bash
python -m scripts.backfill_xmedge_signals --apply --start-date 2026-12-30 --end-date 2027-01-01
```

Retry previously failed calculations:

```bash
python -m scripts.backfill_xmedge_signals --apply --retry-errors --start-date 2026-12-30 --end-date 2027-01-01
```

The script is resumable: successful XM Edge and market-analysis results are
skipped on subsequent runs, while missing or failed analysis can be retried.


## Application structure

The HTTP application entry point is `main.py`. Trading-domain work is separated
into service modules:

- `services/instrument_service.py`: option ticker parsing, identity validation,
  instrument search and compact instrument normalization.
- `services/candle_service.py`: Upstox candle retrieval, exact timestamp and OHLC
  validation, completion wait/retry policy, and volume-profile calculations.
- `services/market_analysis_service.py`: selected option, opposite option and
  NIFTY 50 orchestration plus XM Edge calculation.
- `services/xmedge_signal_service.py`: XM TradeEdge signal engine.

Run unit tests locally with:

```bash
python -m pip install -r requirements.txt
python -m pip install pytest
python -m pytest
```

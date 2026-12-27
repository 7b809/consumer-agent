# Agent C1 — TradingView Payload Collector

Agent C1 is a minimal FastAPI ingestion service. It accepts TradingView webhook requests and appends them to a single MongoDB document for each received IST date. It does not perform signal processing, filtering, aggregation of signal rows, or trading decisions.

## Webhook endpoint

- Method: `POST`
- Path: `/webhook/tradingview`
- Content-Type: `application/json`
- Authentication: none

Example Pine Script alert URL:

```
https://YOUR-RAILWAY-DOMAIN/webhook/tradingview
```

## Daily append storage

Database: `agent_c1`

Collection: `tradingview_webhook_daily`

The document `_id` is the received date in IST format (`YYYY-MM-DD`). Every webhook received on that date updates the same document using an atomic MongoDB append:

- `request_count`, `valid_json_count`, `invalid_json_count`, and `total_rows_received` are incremented.
- `last_received_at` is updated.
- When raw storage is enabled, request metadata and the parsed payload are appended as one element to `raw_requests`.
- When raw storage is enabled, each valid entry stores the parsed JSON value in `payload`. The original HTTP body is never persisted.
- Invalid JSON entries store parsing status and exception type only; the invalid body is not retained.

The unique index on `received_date` protects the one-document-per-date rule. Concurrent requests append to the same daily document.

### Raw payload storage flag

Set this environment variable:

```env
SAVE_RAW_WEBHOOK_DATA=true
```

- `true` (default): append each request's parsed `payload` and request metadata to the daily document's `raw_requests` array. No raw HTTP body is stored.
- `false`: keep the daily document and its counters, but do not save individual request records or payloads.

Restart/redeploy the service after changing the environment variable.

## Daily API exception tracking

Collection: `api_processing_errors_daily`

Each IST date has one document. API exceptions and server-side failures are appended to its `errors` array, with a failure count, UTC/IST timestamps, HTTP method/path, processing stage, status code, exception type, and request ID when available. Exception messages, credentials, and request bodies are deliberately excluded. Failure-record persistence is best-effort so it does not mask the original API failure.

## Dashboard and health

- `/` — displays the selected date's daily request count, row totals, parse totals, and every saved request payload when raw storage is enabled.
- `/health` — checks MongoDB connectivity and reports the raw storage setting.

## Environment

Required:

- `MONGO_URL`
- `MONGO_DB_NAME` (defaults to `agent_c1`)
- `SAVE_RAW_WEBHOOK_DATA` (defaults to `true`)

## Run

```bash
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000
```

## Existing per-request records

Previously stored documents in the legacy `tradingview_webhooks` collection are left untouched. New requests are written to `tradingview_webhook_daily`; no historical data is automatically deleted or rewritten.

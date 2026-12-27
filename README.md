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
- When raw storage is enabled, the complete request is appended as one element to `raw_requests`.
- Each valid entry preserves the decoded JSON in `payload` and the original received JSON text in `raw_body`.
- Invalid JSON entries preserve the received body and its base64 representation.

The unique index on `received_date` protects the one-document-per-date rule. Concurrent requests append to the same daily document.

### Raw payload storage flag

Set this environment variable:

```env
SAVE_RAW_WEBHOOK_DATA=true
```

- `true` (default): save each complete request in the daily document's `raw_requests` array.
- `false`: keep the daily document and its counters, but do not save individual raw request bodies or payloads.

Restart/redeploy the service after changing the environment variable.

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

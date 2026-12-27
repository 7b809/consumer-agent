# Agent C1 — TradingView Payload Collector

Agent C1 is a minimal FastAPI ingestion service. It accepts TradingView webhook requests and stores each request independently in MongoDB without interpreting, filtering, aggregating, or correlating the payload.

## Webhook endpoint

- Method: `POST`
- Path: `/webhook/tradingview`
- Content-Type: `application/json`
- Authentication: none

Example Pine Script alert URL:

```
https://YOUR-RAILWAY-DOMAIN/webhook/tradingview
```

## Storage

Database: `agent_c1`

Collection: `tradingview_webhooks`

Every request is stored as one MongoDB document. For valid JSON, the complete decoded request is preserved in `payload`. Metadata such as source, symbol, timeframe, session date, declared row count, and received row count is added separately for dashboard display; it does not replace or modify the payload.

Invalid JSON requests are also preserved with their raw body and parse status. A storage failure returns HTTP 503 and is logged without exposing credentials or exception contents.

No payload rows are truncated or filtered. Repeated requests are stored as separate documents.

## Dashboard

- `/` — displays all stored webhook requests for the selected received date, including the complete payload.
- `/health` — checks MongoDB connectivity.

## Environment

Required:

- `MONGO_URL`
- `MONGO_DB_NAME` (defaults to `agent_c1`)

## Run

```bash
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000
```

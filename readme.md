# Agent C1 — TradingView Webhook Collector

FastAPI receiver and Bootstrap/Jinja dashboard for the Pine Script pair-monitor.

## MongoDB
Database: `agent_c1`

- `webhook_events`: one document per IST date (`_id=YYYY-MM-DD`). Every incoming event is appended to `events`; events with a tag are correlated in `signals`.
- `eod_analysis`: one document per date containing the complete `eod_table_summary` payload and table rows.

The initial `supertrend_webhook` creates a tag-keyed signal. `xm_levels_webhook` enriches it with XM levels. Exit messages use `tagid` (not `tag_id`) and update the same signal. All collections include `created_at` and `last_updated_at` at document level; individual signals/events have their own timestamps.

## Setup
```bash
python -m venv .venv
# Windows: .venv\\Scripts\\activate
# Linux: source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# Set MONGO_URL in .env
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```
Dashboard: http://localhost:8000/

TradingView alert: select **Any alert() function call** and set webhook URL to `https://YOUR_HOST/webhook/tradingview`. Configure `WEBHOOK_SECRET` and send it as the `X-Webhook-Secret` header if authentication is required.

## Routes
- POST `/webhook/tradingview`
- GET `/health`
- GET `/`, `/events`, `/analysis`
- GET `/api/days`, `/api/day/{date}`

Dates are interpreted in Asia/Kolkata; database timestamps are UTC.

## Unprocessed webhook fallback

Failed authenticated webhook requests are retained in the `unprocessed_webhooks` collection.

- One MongoDB document per IST trading date; `_id` is `YYYY-MM-DD`.
- Each failed request is appended to that date's `requests` array with a unique `request_id`, receive timestamp, endpoint/method, failure code/stage, exception type, parsed payload when available, and original raw body (UTF-8 plus base64 representation).
- Invalid JSON and non-object JSON requests are also retained.
- Requests rejected by webhook-secret authentication are not retained, to avoid persisting unauthenticated/spam traffic. The rejection is logged without logging the supplied secret or request body.
- If MongoDB itself is unavailable, the fallback collection cannot be written either. In that case the API returns a generic fallback-storage-unavailable response and logs only the exception type; consider an independent durable queue if outage-proof capture is required.

### Inspecting fallback requests

- `GET /api/unprocessed/{date}` — fallback requests for one date.
- `GET /api/day/{date}` — includes `unprocessed_webhooks` alongside normal webhook and EOD data.
- `GET /api/days` — includes dates present only in the fallback collection.

## Logging and error privacy

Application actions and failures are logged to the project's `logs/` and `logs_text/` directories. Exception logging records the action, project-relative source file (for example `main.py`), and exception class only. It does not include exception messages, tracebacks, request bodies, webhook secrets, MongoDB connection strings, or absolute machine paths. HTTP error responses are generic and do not expose internal exception details.

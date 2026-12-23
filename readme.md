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

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from copy import deepcopy
from fastapi import FastAPI, Request, Header, HTTPException, Query
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pymongo import MongoClient, ReturnDocument
from core.config import settings
from core.logger import get_logger

logger=get_logger(__file__)
IST=ZoneInfo("Asia/Kolkata")
client=None
def db():
    global client
    if client is None:
        client=MongoClient(settings.MONGO_URL,serverSelectionTimeoutMS=5000,tz_aware=True)
        client.admin.command("ping")
        logger.info("MongoDB connected database=%s",settings.MONGO_DB_NAME)
    return client[settings.MONGO_DB_NAME]
def collections():
    d=db()
    return d["webhook_events"],d["eod_analysis"]
def trading_date(p):
    meta=p.get("meta") if isinstance(p.get("meta"),dict) else {}
    value=meta.get("date") or str(meta.get("datetime_ist","")).split(" ")[0]
    return datetime.strptime(str(value)[:10],"%Y-%m-%d").date().isoformat() if value else datetime.now(IST).date().isoformat()
def webhook_type(p):
    return str(p.get("webhook_type") or ("exit_webhook" if p.get("exit") else "unknown")).lower()
def tag_id(p): return p.get("tag_id") or p.get("tagid") or p.get("tagId")
def persist(p):
    if not isinstance(p,dict): raise ValueError("JSON object required")
    typ=webhook_type(p); day=trading_date(p); tag=tag_id(p); now=datetime.now(timezone.utc); raw=deepcopy(p)
    daily,eod=collections()
    if typ=="eod_table_summary":
        doc=eod.find_one_and_update({"_id":day},{"$setOnInsert":{"created_at":now},
          "$set":{"date":day,"last_updated_at":now,"webhook_type":typ,"payload":raw,
          "rows":raw.get("rows",[]),"total_rows":(raw.get("meta") or {}).get("total_rows",len(raw.get("rows",[]))),
          "eligible_rows":(raw.get("meta") or {}).get("eligible_rows"),"targets_met":(raw.get("meta") or {}).get("targets_met")}},
          upsert=True,return_document=ReturnDocument.AFTER)
        logger.info("EOD summary stored date=%s rows=%s",day,len(raw.get("rows",[])))
        return {"date":day,"collection":"eod_analysis","event_type":typ,"rows":len(raw.get("rows",[]))}
    event={"created_at":now,"last_updated_at":now,"received_at":now,"webhook_type":typ,"tag_id":tag,"signal_event":p.get("signal_event") or p.get("eventid"),"payload":raw}
    daily.update_one({"_id":day},{"$setOnInsert":{"date":day,"created_at":now},"$set":{"last_updated_at":now},"$push":{"events":event}},upsert=True)
    if tag:
        filt={"_id":day,"signals.tag_id":tag}
        if typ=="supertrend_webhook":
            found=daily.find_one(filt,{"_id":1})
            if found:
                daily.update_one(filt,{"$set":{"signals.$.supertrend":raw,"signals.$.last_event_type":typ,"signals.$.last_updated_at":now}})
            else:
                daily.update_one({"_id":day},{"$push":{"signals":{"tag_id":tag,"signal_event":p.get("signal_event"),"created_at":now,"last_updated_at":now,"supertrend":raw,"last_event_type":typ}}})
        else:
            fields={"signals.$.last_payload":raw,"signals.$.last_event_type":typ,"signals.$.last_updated_at":now}
            if typ=="xm_levels_webhook":fields["signals.$.xm_levels"]=raw
            if p.get("exit") is True or typ=="exit_webhook":fields["signals.$.exit"]=raw
            result=daily.update_one(filt,{"$set":fields})
            if result.matched_count==0:
                orphan={"tag_id":tag,"created_at":now,"last_updated_at":now,"last_event_type":typ,"last_payload":raw,"orphan":True}
                if typ=="xm_levels_webhook":orphan["xm_levels"]=raw
                if p.get("exit") is True or typ=="exit_webhook":orphan["exit"]=raw
                daily.update_one({"_id":day},{"$push":{"signals":orphan}})
    logger.info("Webhook saved type=%s date=%s tag=%s",typ,day,tag or "-")
    return {"date":day,"collection":"webhook_events","event_type":typ,"tag_id":tag,"stored":True}

@asynccontextmanager
async def lifespan(app):
    db()
    logger.info("Agent C1 started")
    yield
    if client:client.close()
    logger.info("Agent C1 stopped")
app=FastAPI(title="Agent C1 Webhook Collector",version="1.0.0",lifespan=lifespan)
app.mount("/static",StaticFiles(directory=str(settings.STATIC)),name="static")
templates=Jinja2Templates(directory=str(settings.TEMPLATES))
def days():
    a,b=collections()
    return sorted(set(a.distinct("_id")+b.distinct("_id")),reverse=True)
@app.post("/webhook/tradingview")
async def receive(request:Request,x_webhook_secret:str|None=Header(default=None)):
    if settings.WEBHOOK_SECRET and x_webhook_secret!=settings.WEBHOOK_SECRET:raise HTTPException(401,"Invalid webhook secret")
    try:return {"status":"success",**persist(await request.json())}
    except ValueError as e:raise HTTPException(400,str(e))
    except Exception:
        logger.exception("Webhook persistence error")
        raise HTTPException(500,"Webhook persistence failed")
@app.get("/health")
def health():
    try:db().command("ping");return {"status":"healthy","mongodb":"connected","database":settings.MONGO_DB_NAME}
    except Exception as e:logger.exception("Health check failed");raise HTTPException(503,"MongoDB unavailable")
@app.get("/",response_class=HTMLResponse)
def dashboard(request:Request,date:str|None=Query(default=None)):
    a,b=collections(); ds=days(); selected=date or (ds[0] if ds else datetime.now(IST).date().isoformat())
    doc=a.find_one({"_id":selected}) or {}; eod=b.find_one({"_id":selected}) or {}
    return templates.TemplateResponse(
        request=request,
        name="dashboard.html",
        context={"active":"dashboard","dates":ds,"selected_date":selected,"signal_count":len(doc.get("signals",[])),"event_count":len(doc.get("events",[])),"eod_rows":len(eod.get("rows",[])),"recent_events":list(reversed(doc.get("events",[])[-15:]))}
    )
@app.get("/events",response_class=HTMLResponse)
def event_page(request:Request,date:str|None=None):
    a,_=collections();ds=days();selected=date or (ds[0] if ds else "")
    doc=a.find_one({"_id":selected}) or {}
    return templates.TemplateResponse(
        request=request,
        name="events.html",
        context={"active":"events","dates":ds,"selected_date":selected,"events":list(reversed(doc.get("events",[])))}
    )
@app.get("/analysis",response_class=HTMLResponse)
def analysis_page(request:Request,date:str|None=None):
    _,b=collections();ds=days();selected=date or (ds[0] if ds else "")
    doc=b.find_one({"_id":selected}) or {}
    return templates.TemplateResponse(
        request=request,
        name="analysis.html",
        context={"active":"analysis","dates":ds,"selected_date":selected,"analysis":doc,"rows":doc.get("rows",[])}
    )
@app.get("/api/days")
def api_days():return {"dates":days()}
@app.get("/api/day/{date}")
def api_day(date:str):
    a,b=collections()
    return {"date":date,"webhook_events":a.find_one({"_id":date},{"_id":0}) or {},"eod_analysis":b.find_one({"_id":date},{"_id":0}) or {}}

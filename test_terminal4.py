import json
import time
import httpx
import pytest
from storage import connect
from terminal_notifications import *
from terminal_delivery import capture_paper,capture_live,capture_lab,send_result,capture_briefing
from terminal_views import lookup,view,rankings
from terminal_charts import chart
from test_assistant_queries import setup
from test_assistant_analytics import fill

@pytest.fixture
def db(tmp_path):
    d=connect(str(tmp_path/"terminal.sqlite"));ensure(d)
    yield d
    d.close()

def test_priority_dedup_restart_and_separate_chart_lane(db):
    with db:
        low=enqueue(db,"owner","paper","one","test",priority=5,now=100)
        assert low==enqueue(db,"owner","paper","one","duplicate",priority=5,now=101)
        high=enqueue(db,"owner","live","two","live",priority=0,now=100)
        photo=enqueue(db,"owner","manual_chart","three","",priority=1,now=100)
    assert claim(db,102)["id"]==high
    assert claim(db,102,chart_lane=True)["id"]==photo
    assert claim(db,103)["id"]==low
    assert claim(db,250) is None
    assert db.execute("SELECT COUNT(*) FROM terminal_outbox WHERE state='uncertain'").fetchone()[0]==3

def test_preference_owner_scope_and_replayed_action(db):
    view(db,"alice","p:paper:0");view(db,"alice","p:paper:0")
    assert not prefs(db,"alice")["paper"] and prefs(db,"bob")["paper"]
    with db:
        id=enqueue(db,"alice","paper","a","paper",now=100)
        live=enqueue(db,"alice","live","a","live",now=100)
    assert db.execute("SELECT state FROM terminal_outbox WHERE id=?",(id,)).fetchone()[0]=="suppressed"
    assert claim(db,101)["id"]==live
    with pytest.raises(ValueError):view(db,"alice","p:live:0")

def test_incidents_deduplicated_across_repeated_observations(db):
    incident(db,"owner","entry_feed",True,"stale",100)
    incident(db,"owner","entry_feed",True,"stale again",101)
    incident(db,"owner","entry_feed",False,"fresh",102)
    incident(db,"owner","entry_feed",False,"fresh again",103)
    assert db.execute("SELECT COUNT(*) FROM terminal_outbox").fetchone()[0]==2
    incident(db,"owner","entry_feed",True,"again",104)
    assert db.execute("SELECT generation FROM terminal_incidents").fetchone()[0]==2

def test_live_source_not_marked_delivered_until_telegram_ack(db):
    db.execute("CREATE TABLE live_execution_notices(id INTEGER PRIMARY KEY,telegram_id TEXT,created_ts REAL,body TEXT,delivered_ts REAL)")
    db.execute("INSERT INTO live_execution_notices VALUES(1,'other',100,'Submitted <order>',NULL)");db.commit()
    capture_live(db,101);capture_live(db,102)
    assert db.execute("SELECT COUNT(*) FROM terminal_outbox").fetchone()[0]==1
    assert db.execute("SELECT delivered_ts FROM live_execution_notices").fetchone()[0] is None
    class Client:
        def post(self,url,**kw):
            assert kw["json"]["chat_id"]=="other"
            assert "&lt;order&gt;" in kw["json"]["text"]
            return httpx.Response(200,json={"ok":True,"result":{"message_id":17}})
    send_result(db,Client(),"https://example.invalid/",claim(db,103))
    assert db.execute("SELECT delivered_ts FROM live_execution_notices").fetchone()[0] is not None
    assert db.execute("SELECT state FROM terminal_outbox").fetchone()[0]=="delivered"

def test_rate_limit_only_definite_retry(db):
    with db:id=enqueue(db,"owner","paper","a","body",now=100)
    class Limited:
        def post(self,*a,**k):return httpx.Response(429,json={"ok":False,"parameters":{"retry_after":7}})
    assert send_result(db,Limited(),"https://example.invalid/",claim(db,101))==7
    row=db.execute("SELECT state,next_ts FROM terminal_outbox WHERE id=?",(id,)).fetchone()
    assert row["state"]=="queued"
    class Unknown:
        def post(self,*a,**k):raise httpx.ReadTimeout("ambiguous")
    send_result(db,Unknown(),"https://example.invalid/",claim(db,row["next_ts"]+1))
    assert db.execute("SELECT state FROM terminal_outbox WHERE id=?",(id,)).fetchone()[0]=="uncertain"

def test_paper_capture_atomic_dedup_and_owner_trade_evidence(tmp_path):
    path,f,ids=setup(tmp_path);d=f.db;ensure(d)
    now=time.time()
    fill(d,ids[0],"trade-one",now-20,25)
    d.commit()
    capture_paper(d,"owner",now);capture_paper(d,"owner",now+1)
    rows=d.execute("SELECT * FROM terminal_outbox WHERE category='paper'").fetchall()
    assert len(rows)==2
    assert d.execute("SELECT COUNT(*) FROM research_alert_sent").fetchone()[0]==2
    p=lookup(d,"owner",rows[0]["id"])
    assert p["trade"]["id"]=="trade-one" and p["trade"]["strategy_name"]
    with pytest.raises(ValueError):lookup(d,"other",rows[0]["id"])
    for r in rows:
        for line in trade_buttons(r["id"])["inline_keyboard"]:
            assert all(len(b["callback_data"].encode())<=64 for b in line)
    d.close()

def test_lab_uncertainty_and_no_duplicate_capture(db):
    db.execute("CREATE TABLE oflab_paper_events(id TEXT PRIMARY KEY,ts REAL,kind TEXT,payload TEXT)")
    p={"id":"x","account_id":"a","symbol":"BTCUSDT","side":"long","name":"<lab>","entry":100,"stop":99,"target":102,"entry_ts":100,"updated_at":105,"net_pnl":None,"reason":"missing_data","risk_pct":.05}
    db.execute("INSERT INTO oflab_paper_events VALUES(?,?,?,?)",("event",105,"uncertain",json.dumps(p)));db.commit()
    capture_lab(db,"owner",110);capture_lab(db,"owner",111)
    row=db.execute("SELECT payload FROM terminal_outbox").fetchone()
    body=json.loads(row[0])["text"]
    assert "UNRESOLVED" in body and "&lt;lab&gt;" in body and "5.00%" in body
    assert db.execute("SELECT COUNT(*) FROM terminal_outbox").fetchone()[0]==1

def test_candles_never_substitute_venue_or_future(db):
    db.execute("CREATE TABLE historical_candles(symbol TEXT,frame INTEGER,ts REAL,open REAL,high REAL,low REAL,close REAL)")
    for symbol in ("BINANCE:BTCUSDT","MEXC:BTCUSDT"):
        for ts in (60,120,180,240):
            db.execute("INSERT INTO historical_candles VALUES(?,?,?,?,?,?,?)",(symbol,60,ts,100,102,98,101))
    db.commit()
    p={"symbol":"BITUNIX:BTCUSDT","side":"long","entry":100,"stop":98,"target":102,"entry_ts":240}
    assert chart(db,p,False,240) is None
    p["symbol"]="BINANCE:BTCUSDT"
    assert chart(db,p,False,240).startswith(b"\x89PNG")
    assert chart(db,p,False,120) is None

def test_rankings_exclude_losers_default_and_use_period_pnl(tmp_path):
    path,f,ids=setup(tmp_path);d=f.db;ensure(d)
    now=time.time()
    fill(d,ids[0],"loss",now-1,-20)
    fill(d,ids[1],"gain",now-1,15)
    d.execute("UPDATE research_accounts SET balance=900 WHERE id=?",(ids[0],))
    d.execute("UPDATE research_accounts SET balance=1100 WHERE id=?",(ids[1],));d.commit()
    body,k=rankings(d)
    assert "+10.00%" in body and "-10.00%" not in body
    body,k=rankings(d,"today","losing")
    assert "-20.00" in body and "+15.00" not in body
    assert all(len(b["callback_data"].encode())<=64 for row in k["inline_keyboard"] for b in row)
    d.close()


def test_lab_incident_checks_feed_not_only_heartbeat(db):
    from terminal_delivery import capture_health
    db.execute("CREATE TABLE oflab_worker(id INTEGER PRIMARY KEY,updated_at REAL,payload TEXT)")
    db.execute("INSERT INTO oflab_worker VALUES(1,100,?)",(json.dumps({"fresh_trades":0,"fresh_books":0,"fresh_marks":0,"queue_depth":3124}),));db.commit()
    capture_health(db,"owner",101)
    assert db.execute("SELECT active FROM terminal_incidents WHERE kind='orderflow_worker'").fetchone()[0]==1
    db.execute("UPDATE oflab_worker SET updated_at=102,payload=?",(json.dumps({"fresh_trades":8,"fresh_books":4,"fresh_marks":4,"queue_depth":0}),));db.commit()
    capture_health(db,"owner",103)
    assert db.execute("SELECT active FROM terminal_incidents WHERE kind='orderflow_worker'").fetchone()[0]==0


def test_native_exit_notification_distinguishes_sampled_and_unverified_depth():
    p={"id":"native","symbol":"BITUNIX:BTCUSDT","side":"long","native_paper":True,
       "entry":100,"stop":98,"target":104,"exit_price":104,"entry_ts":100,"exit_ts":160,
       "realized":4,"reason":"target","qty":1,"entry_fee":.06,"exit_fee":.0624,
       "account_id":"pilot","account_balance":1004,"account_return_pct":.4}
    assert "Exit depth unverified" in trade_card(p,"closed",now=161)
    assert "sampled Bitunix depth" in trade_card({**p,"native_exit_depth":"sampled"},"closed",now=161)
    assert "Exit depth unverified" not in trade_card(p,"entry",now=101)

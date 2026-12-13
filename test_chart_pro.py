import io
import json
import time
import pytest
import httpx
from PIL import Image
from storage import connect
from terminal_notifications import ensure,enqueue,claim,toggle,prefs
from terminal_charts import read_candles,ema_points,rsi_points,candle_image,lab_image,comparison_chart,chart
import chart_pro
from terminal_delivery import send_result

@pytest.fixture
def db(tmp_path):
    db=connect(str(tmp_path/"chart.sqlite"))
    ensure(db)
    db.execute("CREATE TABLE historical_candles(symbol TEXT,frame INTEGER,ts REAL,open REAL,high REAL,low REAL,close REAL,volume REAL)")
    for i in range(40):
        for symbol in ("BINANCE:BTCUSDT","MEXC:BTCUSDT"):
            p=100+i*.2
            db.execute("INSERT INTO historical_candles VALUES(?,?,?,?,?,?,?,?)",(symbol,60,i*60,p,p+1,p-1,p+.3,100+i))
    db.commit()
    yield db
    db.close()

def test_commands_explicit_venue_and_reject_invalid():
    assert chart_pro.parse_command("/chart BTC 1m ema rsi")=={"type":"market","symbol":"BINANCE:BTCUSDT","frame":60,"indicators":["ema","rsi"]}
    assert chart_pro.parse_command("/chart MEXC:BTC 5m")["symbol"]=="MEXC:BTCUSDT"
    assert chart_pro.parse_command("/flow XRP")["symbol"]=="XRPUSDT"
    assert chart_pro.parse_command("/heatmap")["mode"]=="heatmap"
    assert chart_pro.parse_command("/compare abcdef 123456")["accounts"]==["abcdef","123456"]
    for raw in ("/chart DOGE 10m","/chart BTC 1m fake","/flow DOGE","/chart OTHER:BTC 5m","/equity nope"):
        with pytest.raises(ValueError):chart_pro.parse_command(raw)
    assert chart_pro.parse_command("hello") is None

def test_venue_and_as_of_and_real_png(db):
    assert read_candles(db,"BITUNIX:BTCUSDT",60,1800)==[]
    rows=read_candles(db,"BINANCE:BTCUSDT",60,1800)
    assert len(rows)==30 and rows[-1]["ts"]==1740
    assert all(r["ts"]+60<=1800 for r in rows)
    p={"symbol":"BINANCE:BTCUSDT","side":"short","entry":105,"stop":109,"target":100,"entry_ts":1700,"exit_ts":1850,"exit_price":99}
    image=Image.open(io.BytesIO(chart(db,p,False,1800)))
    assert image.size==(1440,1320)
    assert chart(db,{**p,"entry_ts":1900},False,1800) is None
    assert chart(db,{**p,"symbol":"BITUNIX:BTCUSDT"},False,1800) is None
    assert candle_image(db,p["symbol"],60,1800,indicators=("ema","rsi")).startswith(b"\x89PNG")

def test_indicators_restart_after_gap(db):
    rows=read_candles(db,"BINANCE:BTCUSDT",60,2400)
    rows=rows[:25]+rows[26:]
    a=ema_points(rows,60);b=rsi_points(rows,60)
    assert a[24] is not None and b[24] is not None
    assert a[25] is None and b[25] is None

def test_cache_and_capacity(db,monkeypatch):
    chart_pro.CACHE.clear();monkeypatch.setattr(chart_pro,"CACHE_BYTES",0)
    spec={"type":"market","symbol":"BINANCE:BTCUSDT","frame":60,"indicators":[],"as_of":1800}
    first=chart_pro.render(db,{"chart_pro":spec})
    assert first
    monkeypatch.setattr(chart_pro,"candle_image",lambda *a,**k:pytest.fail("cache not reused"))
    assert chart_pro.render(db,{"chart_pro":spec})==first
    for i in range(8):
        chart_pro.request(db,"owner",chart_pro.parse_command("/chart BTC 1m"),now=1800+i*5)
    with pytest.raises(ValueError):chart_pro.request(db,"owner",chart_pro.parse_command("/chart BTC 1m"),now=1840)
    assert chart_pro.pending(db,"owner")==8
    chart_pro.CACHE.clear()

def test_delivered_photo_is_linked_to_trade(db):
    p={"symbol":"BINANCE:BTCUSDT","side":"long","entry":104,"stop":100,"target":109,"entry_ts":1780}
    with db:enqueue(db,"owner","manual_chart","photo","",now=1800,extra={"trade":p,"as_of":1800,"reply_to":42,"kind":"entry"})
    row=claim(db,1800,chart_lane=True)
    class Client:
        def post(self,url,**kw):
            assert url.endswith("sendPhoto")
            assert json.loads(kw["data"]["reply_parameters"])["message_id"]==42
            assert kw["files"]["photo"][1].startswith(b"\x89PNG")
            return httpx.Response(200,json={"ok":True,"result":{"message_id":43}})
    send_result(db,Client(),"https://example.invalid/",row)
    assert db.execute("SELECT state FROM terminal_outbox WHERE id=?",(row["id"],)).fetchone()[0]=="delivered"

def test_automatic_entry_enqueue_is_suppressed_even_with_old_preferences(db):
    db.execute("INSERT INTO terminal_prefs VALUES(?,?)",("owner",json.dumps({"charts":True,"chart_entry":True})));db.commit()
    assert "charts" not in prefs(db,"owner") and "chart_entry" not in prefs(db,"owner")
    with db:identifier=enqueue(db,"owner","charts","photo","",now=1800,extra={"kind":"entry"})
    assert claim(db,1800,chart_lane=True) is None
    assert db.execute("SELECT state FROM terminal_outbox WHERE id=?",(identifier,)).fetchone()[0]=="suppressed"

def test_lab_missing_and_equity_missing(db):
    assert lab_image(db,"BTCUSDT",1800) is None
    assert comparison_chart(db,["a","b"],1800) is None


@pytest.mark.parametrize("lab",[False,True])
@pytest.mark.parametrize("kind",["entry","closed"])
def test_trade_alert_has_chart_button_but_no_automatic_photo(db,lab,kind):
    # Old saved preference must not override on-demand exit chart policy.
    db.execute("INSERT INTO terminal_prefs VALUES(?,?)",("owner",json.dumps({"charts":True,"chart_entry":True,"chart_exit":True})));db.commit()
    p={"id":"trade-1","symbol":"BINANCE:BTCUSDT","side":"long","entry":104,"stop":100,"target":109,"entry_ts":1700,"exit_ts":1800,"exit_price":109,"realized":5,"reason":"target"}
    with db:identifier=enqueue(db,"owner","lab" if lab else "paper","close","Trade closed",now=1800,extra={"trade":p,"kind":kind,"lab":lab})
    class Client:
        def post(self,url,**kw):
            assert url.endswith("sendMessage")
            buttons=kw["json"]["reply_markup"]["inline_keyboard"]
            assert any(b["text"]=="📈 View trade chart" and b["callback_data"]=="t4:chart:"+identifier for row in buttons for b in row)
            return httpx.Response(200,json={"ok":True,"result":{"message_id":42}})
    send_result(db,Client(),"https://example.invalid/",claim(db,1800))
    assert claim(db,1800,chart_lane=True) is None
    from terminal_views import view
    view(db,"owner","chart:"+identifier)
    row=claim(db,time.time()+1,chart_lane=True)
    assert row["category"]=="manual_chart"
    data=json.loads(row["payload"])
    assert data["as_of"]==(1800 if kind=="closed" else 1700) and data["reply_to"]=="42" and data["trade"]["exit_price"]==109

@pytest.mark.parametrize("kind",["entry","closed",None])
def test_already_queued_automatic_image_suppressed(db,kind):
    p={"symbol":"BINANCE:BTCUSDT","side":"short","entry":104,"stop":109,"target":100,"entry_ts":1700,"exit_ts":1800}
    with db:
        identifier=enqueue(db,"owner","charts","old-image","",now=1800,extra={"trade":p,"as_of":1800,"kind":kind})
        db.execute("UPDATE terminal_outbox SET state='queued' WHERE id=?",(identifier,))
    row=claim(db,1800,chart_lane=True)
    class Client:
        def post(self,*a,**k):pytest.fail("Automatic image sent")
    send_result(db,Client(),"https://example.invalid/",row)
    assert db.execute("SELECT state FROM terminal_outbox WHERE id=?",(row["id"],)).fetchone()[0]=="suppressed"


def test_same_venue_fallback_and_execution_only(db):
    from terminal_charts import chart
    p={"id":"recorded","symbol":"MEXC:JOEUSDT","side":"long","entry":100,"stop":99,"target":102,"entry_ts":1700,"exit_ts":1800,"exit_price":98.9,"reason":"stop","realized":-12}
    # Only matching 5m candles exist. Never substitute BTC or other venues.
    for ts in (600,900,1200,1500):
        db.execute("INSERT INTO historical_candles VALUES(?,?,?,?,?,?,?,?)",(p["symbol"],300,ts,100,102,98,101,10))
    db.commit()
    assert Image.open(io.BytesIO(chart(db,p,False,1800))).size==(1440,1320)
    db.execute("DELETE FROM historical_candles WHERE symbol=?",(p["symbol"],));db.commit()
    assert chart(db,p,False,1800).startswith(b"\x89PNG")
    assert chart(db,{**p,"id":None},False,1800) is None

def test_stop_overrun_distinct_from_model_slippage_and_evidence_cutoff(db):
    from price_integrity import ensure_schema
    from terminal_charts import execution_evidence,stop_metrics
    ensure_schema(db)
    p={"id":"trade","symbol":"MEXC:TNSRUSDT","side":"long","entry":.017318655,"stop":.016625909,"target":.018011401,"entry_ts":1700,"exit_ts":1800,"exit_price":.01655172,"reason":"stop"}
    db.execute("INSERT INTO research_fill_evidence VALUES(?,?,?,?,?,?,?,?)",("trade","exit",p["symbol"],1799,.01656,p["stop"],p["exit_price"],1800))
    db.commit()
    e=execution_evidence(db,p,1800)
    m=stop_metrics(p,e,1800)
    assert m["model_slippage_pct"]==pytest.approx(.05)
    assert m["stop_overrun_pct"]==pytest.approx(.446225,abs=.0001)
    assert execution_evidence(db,p,1799)=={}
    assert stop_metrics(p,e,1799)=={}
    assert execution_evidence(db,{**p,"symbol":"BINANCE:TNSRUSDT"},1800)=={}
    short={**p,"side":"short","stop":100,"exit_price":101}
    assert stop_metrics(short,{"exit":{"observed_price":100.5}},1800)["stop_overrun_pct"]==1


def test_original_entry_button_refreshes_closed_trade(db):
    db.execute("CREATE TABLE research_positions(id TEXT PRIMARY KEY,symbol TEXT,exit_ts REAL,exit_price REAL,realized REAL)")
    db.execute("INSERT INTO research_positions VALUES(?,?,?,?,?)",("recorded","BINANCE:BTCUSDT",1800,99,-5));db.commit()
    p={"trade":{"id":"recorded","symbol":"BINANCE:BTCUSDT","side":"long","entry_ts":1700,"entry":100,"stop":99,"target":102},"kind":"entry","reply_to":42}
    identifier=chart_pro.request_trade(db,"owner","original",p,now=1900)
    row=db.execute("SELECT payload FROM terminal_outbox WHERE id=?",(identifier,)).fetchone()
    payload=json.loads(row[0])
    assert payload["as_of"]==1800 and payload["trade"]["exit_price"]==99 and payload["reply_to"]==42


def test_open_position_snapshot_uses_same_venue_mark_and_current_cutoff(db):
    db.execute("CREATE TABLE research_positions(id TEXT PRIMARY KEY,symbol TEXT,exit_ts REAL,qty REAL,entry_fee REAL)")
    db.execute("INSERT INTO research_positions VALUES(?,?,?,?,?)",("open","BINANCE:BTCUSDT",None,10,.6))
    db.execute("CREATE TABLE research_prices(symbol TEXT PRIMARY KEY,ts REAL,price REAL)")
    db.execute("INSERT INTO research_prices VALUES(?,?,?)",("BINANCE:BTCUSDT",1799,103))
    db.execute("INSERT INTO research_prices VALUES(?,?,?)",("BITUNIX:BTCUSDT",1799,90))
    db.commit()
    trade={"id":"open","symbol":"BINANCE:BTCUSDT","side":"long","entry_ts":1700,"entry":100,"stop":99,"target":105}
    identifier=chart_pro.request_trade(db,"owner","open-alert",{"trade":trade,"kind":"entry"},now=1800)
    payload=json.loads(db.execute("SELECT payload FROM terminal_outbox WHERE id=?",(identifier,)).fetchone()[0])
    assert payload["as_of"]==1800
    snap=payload["trade"]["chart_snapshot"]
    assert snap["mark_price"]==103 and snap["mark_status"]=="fresh"
    assert snap["unrealized_estimate"]>0
    assert chart(db,payload["trade"],False,1800).startswith(b"\x89PNG")
    identifier=chart_pro.request_trade(db,"owner","open-alert",{"trade":trade,"kind":"entry"},now=1840)
    stale=json.loads(db.execute("SELECT payload FROM terminal_outbox WHERE id=?",(identifier,)).fetchone()[0])
    assert stale["trade"]["chart_snapshot"]["mark_status"]=="stale_or_invalid"
    assert stale["trade"]["chart_snapshot"]["mark_price"] is None

def test_current_price_only_valid_for_request_window():
    from terminal_charts import current_mark
    p={"entry_ts":100,"entry":10,"chart_snapshot":{"mark_status":"fresh","mark_price":11,"mark_ts":110}}
    assert current_mark(p,120)==11
    assert current_mark(p,109) is None
    assert current_mark(p,141) is None
    assert current_mark({**p,"exit_ts":115},120) is None

def test_open_sequence_gap_visible(db):
    from research_continuity import Coverage,report_open
    from price_integrity import ensure_schema,record
    ensure_schema(db);c=Coverage(db)
    symbol="BINANCE:BTCUSDT"
    record(db,"open","entry",{"symbol":symbol,"ts":1700,"price":100,"exchange_trade_id":"100"},100)
    c.observe(symbol,"100",1700);c.observe(symbol,"101",1701);c.flush()
    assert report_open(db,{"id":"open","symbol":symbol})["status"]=="contiguous_through_last_recorded_id"
    c.observe(symbol,"104",1704);c.flush()
    assert report_open(db,{"id":"open","symbol":symbol})["status"]=="gap_detected"


def test_short_execution_zoom_and_retrospective_exit_candle(db):
    from terminal_charts import trade_candle_window
    p={"id":"zoom","symbol":"BINANCE:BTCUSDT","side":"short","entry":105,"stop":110,"target":100,
       "entry_ts":1380,"exit_ts":1512,"exit_price":100,"reason":"target"}
    rows,retrospective=trade_candle_window(db,p["symbol"],60,1512,p,review_as_of=1512)
    assert not retrospective
    assert rows[0]["ts"]==1020 and rows[-1]["ts"]==1440
    rows,retrospective=trade_candle_window(db,p["symbol"],60,1512,p,review_as_of=1560)
    assert retrospective and rows[-1]["ts"]==1500
    assert all(r["ts"]<=1500 for r in rows)
    rows,retrospective=trade_candle_window(db,"BITUNIX:BTCUSDT",60,1512,p,review_as_of=1560)
    assert not rows and not retrospective
    assert Image.open(io.BytesIO(chart(db,p,False,1512,review_as_of=1560))).size==(1440,1320)

def test_closed_chart_request_preserves_exit_and_records_review_time(db):
    p={"id":"review","symbol":"BINANCE:BTCUSDT","side":"short","entry":105,"stop":110,"target":100,
       "entry_ts":1380,"exit_ts":1512,"exit_price":100,"reason":"target"}
    identifier=chart_pro.request_trade(db,"owner","review",{"trade":p,"kind":"closed"},now=1561)
    payload=json.loads(db.execute("SELECT payload FROM terminal_outbox WHERE id=?",(identifier,)).fetchone()[0])
    assert payload["as_of"]==1512
    assert payload["review_as_of"]==1561

def test_marker_actions_at_exact_execution_coordinates(monkeypatch):
    import terminal_charts as tc
    labels=[];lines=[]
    class Draw:
        def line(self,coords,**kw):lines.append(tuple(coords))
        def ellipse(self,*a,**kw):pass
        def rounded_rectangle(self,*a,**kw):pass
    monkeypatch.setattr(tc,"label",lambda d,xy,s,*a,**k:labels.append(s))
    monkeypatch.setattr(tc,"text",lambda d,xy,s,*a,**k:labels.append(s))
    p={"side":"short","entry_ts":1380,"exit_ts":1512,"entry":105,"exit_price":100}
    tc.markers(Draw(),p,1512,1020,1560,lambda t:t-1000,lambda v:500-v)
    assert "SELL TO OPEN" in labels and "BUY TO CLOSE" in labels
    assert (380,tc.TOP,380,tc.BOTTOM) in lines
    assert (512,tc.TOP,512,tc.BOTTOM) in lines
    labels.clear()
    tc.markers(Draw(),{**p,"side":"long"},1512,1020,1560,lambda t:t-1000,lambda v:500-v)
    assert "BUY TO OPEN" in labels and "SELL TO CLOSE" in labels


def test_chart_coverage_counts_missing_tail_and_multiple_internal_slots(db):
    from terminal_charts import missing_candle_slots
    rows=[{"ts":720},{"ts":900},{"ts":960}]
    assert missing_candle_slots(rows,60,1082)==[780,840,1020]
    assert missing_candle_slots(rows,60,1020)==[780,840]
    assert missing_candle_slots([{"ts":960}],60,1019)==[]

def test_trade_chart_refresh_repairs_missing_closed_bar_without_writing(db):
    from terminal_charts import trade_candle_window,missing_candle_slots
    symbol="BINANCE:BTCUSDT"
    db.execute("DELETE FROM historical_candles WHERE symbol=? AND ts=?",(symbol,1680))
    db.commit()
    p={"symbol":symbol,"side":"short","entry_ts":1742,"entry":105,"stop":110,"target":100}
    calls=[]
    def refresh(sym,frame,end):
        calls.append((sym,frame,end))
        return [{"ts":t,"open":105,"high":106,"low":104,"close":105,"volume":10} for t in (1680,1740,1800)]
    rows,review=trade_candle_window(db,symbol,60,1765,p,refresh=refresh)
    assert calls==[(symbol,60,1740)]
    assert not review and not missing_candle_slots(rows,60,1765)
    assert rows[-1]["ts"]==1680
    assert not db.execute("SELECT 1 FROM historical_candles WHERE symbol=? AND ts=?",(symbol,1680)).fetchone()

def test_refresh_respects_venue_and_closed_review_cutoff(db):
    from terminal_charts import trade_candle_window
    p={"symbol":"BITUNIX:SQDUSDT","side":"long","entry_ts":1380,"exit_ts":1512,"entry":1,"stop":.9,"target":1.1,"exit_price":1.1}
    calls=[]
    def refresh(sym,frame,end):
        calls.append((sym,frame,end))
        return [{"ts":t,"open":1,"high":1.2,"low":.9,"close":1.1,"volume":10} for t in range(1020,1620,60)]
    rows,review=trade_candle_window(db,p["symbol"],60,1512,p,review_as_of=1560,refresh=refresh)
    assert calls==[(p["symbol"],60,1560)]
    assert review and rows[-1]["ts"]==1500
    assert all(r["ts"]+60<=1560 for r in rows)

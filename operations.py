"""Bounded read models for research operations; all values come from stored state."""
import json
import time
from functools import lru_cache
from collections import defaultdict
from storage import connect
from jobs import Jobs
from ai_budget import Budget
from dynamic import DynamicWorker,market_regimes,opportunity_score
from lifecycle import Lifecycle
from factory import Factory


@lru_cache(maxsize=8)
def initialize(path):
    for cls in (Factory,DynamicWorker,Jobs,Budget,Lifecycle):
        obj=cls(path);obj.db.close()
    db=connect(path)
    db.executescript('''
    CREATE TABLE IF NOT EXISTS feature_checkpoints(symbol TEXT PRIMARY KEY,state TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS service_health(name TEXT PRIMARY KEY,ts REAL NOT NULL,detail TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS equity_history(account_id TEXT NOT NULL,ts REAL NOT NULL,equity REAL,balance REAL NOT NULL,PRIMARY KEY(account_id,ts));
    CREATE INDEX IF NOT EXISTS evidence_strategy_phase ON strategy_evidence(strategy_id,phase,end_ts);
    CREATE INDEX IF NOT EXISTS positions_account_exit ON research_positions(account_id,exit_ts);
    ''')
    db.commit();db.close()


def heartbeat(path,name,detail):
    db=connect(path)
    try:
        with db:
            db.execute('INSERT INTO service_health VALUES(?,?,?) ON CONFLICT(name) DO UPDATE SET ts=excluded.ts,detail=excluded.detail',(name,time.time(),json.dumps(detail,allow_nan=False)))
    finally:db.close()


def overview(path):
    initialize(path)
    db=connect(path)
    try:
        start=time.perf_counter()
        counts={name:db.execute(sql).fetchone()[0] for name,sql in {
            'strategies':'SELECT count(*) FROM strategy_registry',
            'active':'SELECT count(*) FROM dynamic_active',
            'accounts':'SELECT count(*) FROM research_accounts',
            'open_positions':'SELECT count(*) FROM research_positions WHERE exit_ts IS NULL',
            'closed_positions':'SELECT count(*) FROM research_positions WHERE exit_ts IS NOT NULL',
            'markets':'SELECT count(*) FROM research_prices',
            'queued':"SELECT count(*) FROM research_jobs WHERE status='queued'",
            'running':"SELECT count(*) FROM research_jobs WHERE status='running'"}.items()}
        now=time.time()
        services=[{**dict(r),'age_seconds':max(0,now-r['ts'])} for r in db.execute('SELECT * FROM service_health')]
        return {'counts':counts,'services':services,'database_query_ms':round((time.perf_counter()-start)*1000,2),'paper_only':True,'measured_at':now}
    finally:db.close()


def radar(path):
    db=connect(path)
    try:
        result=[]
        for row in db.execute('SELECT f.*,p.ts,p.price FROM feature_checkpoints f JOIN research_prices p ON p.symbol=f.symbol'):
            state=json.loads(row['state']);v={(n,f):x for n,f,x in state['values']}
            ts=row['ts'];labels=set(market_regimes(v,ts));scanners=set()
            for frame in (5,15,30,60,300,900,3600):
                if not 0<=ts-v.get(('_bar_end',frame),-1)<frame:continue
                get=lambda key:v.get((key,frame),0)
                if abs(get('return_pct'))>max(.15,get('atr_pct')):scanners.add('momentum')
                if get('bull_sweep') or get('bear_sweep'):scanners.add('liquidity_sweep')
                if get('breakout_pct')>0 or get('bear_breakout_pct')>0:scanners.add('breakout')
                if get('bollinger_width') and get('bollinger_width')<1:scanners.add('compression')
                if abs(get('zscore'))>=2:scanners.add('mean_reversion')
                if get('swing_trend'):scanners.add('trend_continuation')
                if get('bull_flow_divergence') or get('bear_flow_divergence'):scanners.add('signed_volume_divergence_proxy')
                if frame<=60 and (abs(get('return_pct'))>get('atr_pct') or get('volume_ratio')>2):scanners.add('scalp')
            result.append({'symbol':row['symbol'],'ts':ts,'price':row['price'],'stale':time.time()-ts>30,'regimes':sorted(labels),'scanners':sorted(scanners),'score':opportunity_score(v,ts)})
        return sorted(result,key=lambda x:x['score'],reverse=True)
    finally:db.close()


def capture_equity(path):
    from equity import snapshot
    rows=snapshot(path,time.time())
    db=connect(path)
    try:
        with db:
            for r in rows:db.execute('INSERT INTO equity_history VALUES(?,?,?,?) ON CONFLICT DO NOTHING',(r['id'],int(time.time()//300)*300,r['equity_before_funding'],r['balance']))
    finally:db.close()

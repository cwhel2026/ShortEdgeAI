import concurrent.futures
import json
import pytest
from jobs import Jobs
from universal import UniversalLedger
from ai_budget import Budget,BudgetExceeded
from recorder import Recorder
from reversal import Trade
from storage import trade_pages
from factory import validate

@pytest.mark.parametrize('side,exit_price',[('long',110),('short',90)])
def test_partial_restart_duplicate_accounting(tmp_path,side,exit_price):
    path=tmp_path/'ledger'
    l=UniversalLedger(path);l.account('a')
    assert l.open('p','a','BTC',side,0,100,10,1,90 if side=='long' else 110,120 if side=='long' else 80,100)
    assert l.exit('p','tp1',1,exit_price,.4,0,'partial',4)
    assert not l.exit('p','tp1',1,exit_price,.4,0,'partial',4)
    l.db.close();l=UniversalLedger(path)
    assert l.close('p',2,exit_price,.6,0,'target')
    assert not l.close('p',2,exit_price,.6,0,'target')
    assert l.db.execute('SELECT balance FROM research_accounts').fetchone()[0]==pytest.approx(10098)
    assert l.db.execute('SELECT realized FROM research_positions').fetchone()[0]==pytest.approx(98)
    assert l.db.execute('SELECT sum(qty) FROM research_exits').fetchone()[0]==10
    l.db.close()

def test_concurrent_exposure(tmp_path):
    path=tmp_path/'ledger';l=UniversalLedger(path);l.account('a',1000,100);l.db.close()
    def open_one(i):
        x=UniversalLedger(path)
        try:return x.open(str(i),'a',str(i),'long',1,100,1,0,90,110,20)
        finally:x.db.close()
    with concurrent.futures.ThreadPoolExecutor(4) as pool: assert sum(pool.map(open_one,range(8)))==1

def test_queue_claim_lease_restart(tmp_path):
    path=tmp_path/'jobs';q=Jobs(path)
    assert q.enqueue('a','replay',{},'scalp',now=1)
    assert not q.enqueue('a','replay',{},'scalp',now=1)
    first=q.claim('replay',now=2,lease=2)
    assert not q.claim('replay',now=3)
    second=q.claim('replay',now=5)
    with pytest.raises(RuntimeError):q.finish(first,{},now=5)
    q.finish(second,{},now=6)
    assert not q.claim('replay',now=7)
    q.db.close()

def test_budget_fail_closed_and_reconcile(tmp_path,monkeypatch):
    monkeypatch.setenv('AI_INPUT_USD_PER_MILLION','1');monkeypatch.setenv('AI_OUTPUT_USD_PER_MILLION','1')
    b=Budget(tmp_path/'budget')
    b.reserve('a','model',500000,500000)
    with pytest.raises(BudgetExceeded):b.reserve('b','model',500000,500000)
    b.settle('a',{'prompt_tokens':10,'completion_tokens':20})
    b.reserve('b','model',500000,500000)
    with pytest.raises(BudgetExceeded):b.reserve('b','model',1,1)
    b.db.close()

def test_paginated_ticks_same_timestamp(tmp_path):
    r=Recorder(tmp_path/'ticks')
    r.import_batch((s,str(i),Trade(i//3+1,100,1,'buy')) for s in ['A','B'] for i in range(10))
    rows=list(trade_pages(r.db,0,100,2))
    assert len(rows)==20
    assert len({(x['symbol'],x['trade_id']) for x in rows})==20
    r.close()

def test_nested_transaction_rollback(tmp_path):
    from storage import connect
    db=connect(tmp_path/'nested');db.execute('CREATE TABLE test(id INTEGER)');db.commit()
    with pytest.raises(RuntimeError):
        with db:
            db.execute('INSERT INTO test VALUES(1)')
            with db:db.execute('INSERT INTO test VALUES(2)')
            raise RuntimeError('crash before checkpoint')
    assert db.execute('SELECT count(*) FROM test').fetchone()[0]==0
    db.close()

def test_features_restart_equivalence():
    from features import Features
    a=Features()
    for i in range(100):a.observe('A',Trade(i*5,100+i%7,1,'buy'))
    b=Features();b.restore_symbol('A',json.loads(json.dumps(a.dump_symbol('A'))))
    for i in range(100,200):
        tick=Trade(i*5,100+i%7,1,'sell')
        assert a.observe('A',tick)==b.observe('A',tick)

def spec():
    return {'direction':'long','entries':{'long':[{'feature':'rsi','frame':5,'op':'<','value':30}]},'stop_pct':.05,'target_pct':.1,'hold_seconds':60,'execution':{'fee_bps':0,'slippage_bps':0},'management':{'take_profits':[{'at_pct':.01,'fraction':.4}]}}

def test_dynamic_partial_pause_restart(tmp_path):
    from dynamic import DynamicWorker
    from lifecycle import Lifecycle
    path=tmp_path/'dynamic';w=DynamicWorker(path);s=spec();w.activate('a',s)
    values={('rsi',5):20,('_bar_end',5):5}
    w.observe('BTC',5,100,values);w.observe('BTC',6,100,values)
    w.observe('BTC',7,102,values)
    assert w.db.execute('SELECT qty FROM research_positions').fetchone()[0]==pytest.approx(.6)
    life=Lifecycle(path);life.set('a','paused','test');life.db.close();w.db.close()
    w=DynamicWorker(path);w.observe('BTC',8,102,values)
    assert w.db.execute('SELECT count(*) FROM research_exits').fetchone()[0]==1
    w.observe('BTC',9,111,values)
    assert w.db.execute('SELECT balance FROM research_accounts').fetchone()[0]==pytest.approx(10007.4)
    w.db.close()

@pytest.mark.parametrize('change',[{'latency_seconds':2},{'max_participation':.01},{'max_adverse_pct':.001}])
def test_execution_constraints(tmp_path,change):
    from dynamic import DynamicWorker
    w=DynamicWorker(tmp_path/'d');s=spec();s['execution'].update(change);w.activate('a',s)
    values={('rsi',5):20,('_bar_end',5):5}
    w.observe('BTC',5,100,values,1)
    w.observe('BTC',6,101,values,1)
    assert w.db.execute('SELECT count(*) FROM research_positions').fetchone()[0]==0
    w.db.close()

def test_no_stale_entries(tmp_path):
    from dynamic import DynamicWorker
    w=DynamicWorker(tmp_path/'d');w.activate('a',spec())
    w.observe('BTC',100,100,{('rsi',5):20,('_bar_end',5):5})
    assert not w.db.execute('SELECT * FROM dynamic_pending').fetchone()
    w.observe('BTC',105,100,{('rsi',5):20,('_bar_end',5):105},allow_entries=False)
    assert not w.db.execute('SELECT * FROM dynamic_pending').fetchone()
    w.db.close()

def test_final_holdout_hidden_from_ai(tmp_path):
    from factory import Factory
    f=Factory(tmp_path/'d');id=f.register(spec(),'test')
    f.evidence(id,'holdout',1,2,{'secret_final':True})
    f.evidence(id,'backtest',0,1,{'exploratory':True})
    assert all(e['phase']!='holdout' for e in f.research_memory()['evidence'])
    f.db.close()

def test_candle_holes(tmp_path):
    from candles import Candles
    c=Candles(tmp_path/'c');c.ingest('A',60,[(0,1,1,1,1,1),(120,1,1,1,1,1)],180)
    assert c.gaps('A',60,0,180)==[(60,120)]
    assert c.coverage()[0]['missing_within_bounds']==1
    c.ingest('A',60,[(60,1,1,1,1,1)],180)
    assert not c.gaps('A',60,0,180)
    c.close()

def test_http_auth_and_empty_operations(tmp_path,monkeypatch):
    from fastapi.testclient import TestClient
    from app import app
    monkeypatch.setenv('PAPER_DB',str(tmp_path/'app'));monkeypatch.setenv('TRADE_DB',str(tmp_path/'app'))
    monkeypatch.delenv('DATABASE_URL',raising=False);monkeypatch.setenv('DASHBOARD_TOKEN','test-only')
    with TestClient(app) as c:
        assert c.get('/research/jobs').status_code==401
        headers={'Authorization':'Bearer test-only'}
        for endpoint in ('/system/overview','/research/jobs','/system/costs','/research/radar','/research/leaderboard','/research/equity','/research/data/coverage'):
            assert c.get(endpoint,headers=headers).status_code==200,endpoint
        assert 'Backtesting' in c.get('/').text

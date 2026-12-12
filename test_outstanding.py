import json
import hashlib
import pytest
from cryptography.fernet import Fernet
from live_accounts import LiveAccounts
from telegram_bot import risk_dialog
from universal import UniversalLedger
from architect import evolution_context,mutation_changes
from dry_run_worker import scan,risk_usage,diagnostics

SPEC={"direction":"long","entries":{"long":[{"feature":"rsi","frame":60,"op":"<","value":30}]},"stop_pct":.03,"target_pct":.06}
CONTRACT={"symbolStatus":"OPEN","isApiSupported":True,"minLeverage":1,"maxLeverage":10,"basePrecision":3,"minTradeVolume":"0.001","maxMarketOrderVolume":"100"}

@pytest.fixture
def store(tmp_path,monkeypatch):
    path=str(tmp_path/'paper.db')
    ledger=UniversalLedger(path)
    ledger.db.execute("INSERT INTO research_accounts VALUES(?,?,?,?)",('a'*64,1000,1000,1000))
    ledger.db.commit(); ledger.db.close()
    monkeypatch.setenv('LIVE_CREDENTIAL_KEY',Fernet.generate_key().decode())
    s=LiveAccounts(path)
    s.enroll('alice',s.issue('admin','invite'))
    yield s
    s.close()

def test_risk_dialog_confirmation_restart_isolation(store):
    assert 'LEVERAGE' in risk_dialog(store,'alice','Strategy ID: '+'a'*12)[0]
    assert risk_dialog(store,'bob','100') is None
    assert 'valid number' in risk_dialog(store,'alice','nan')[0]
    for raw in ['20','2','💵 Fixed USDT size','100']: result=risk_dialog(store,'alice',raw)
    assert 'Review' in result[0]
    assert store.preferences('alice')['settings'] is None
    other=LiveAccounts(store.db.execute('PRAGMA database_list').fetchone()['file'])
    other.balance=lambda owner: {'available_usdt':'750'}
    try:
        msg=risk_dialog(other,'alice','✅ Save strategy settings')[0]
        assert 'strategy' in msg.lower()
    finally: other.close()
    assert store.preferences('alice')['settings']['max_positions']==2
    assert store.preferences('alice')['settings']['capital']==750
    assert store.preferences('alice')['settings']['leverage']==20
    assert not store.preferences('alice')['settings']['execution_enabled']

def test_risk_dialog_expiry_and_cancel(store):
    risk_dialog(store,'alice','Strategy ID: '+'a'*12,now=0)
    assert 'expired' in risk_dialog(store,'alice','✅ Save strategy settings',now=601)[0]
    risk_dialog(store,'alice','Strategy ID: '+'a'*12)
    risk_dialog(store,'alice','❌ Cancel setup')
    assert risk_dialog(store,'alice','100') is None

@pytest.mark.parametrize('payload',[{'code':10007},{'code':0,'data':{'available':'NaN'}},{'code':0,'data':{'available':'-1'}}])
def test_failed_verification_clears_status(store,monkeypatch,payload):
    store.save(store.issue('alice','connect'),'fake-key-123','fake-secret-123')
    import httpx
    def get(self,url,**kw): return httpx.Response(200,json=payload,request=httpx.Request('GET',url))
    monkeypatch.setattr(httpx.Client,'get',get)
    with pytest.raises(ValueError): store.balance('alice')
    assert not store.status('alice')['exchange_verified']
    assert store.status('alice')['verification_outcome']=='failed'

def test_signature_verification_and_rotation(store,monkeypatch):
    import httpx
    store.save(store.issue('alice','connect'),'fake-key-123','fake-secret-123')
    def get(self,url,**kw):
        h=kw['headers']; sha=lambda x:hashlib.sha256(x.encode()).hexdigest()
        assert url=='https://fapi.bitunix.com/api/v1/futures/account'
        assert kw['params']=={'marginCoin':'USDT'}
        assert h['sign']==sha(sha(h['nonce']+h['timestamp']+'fake-key-123marginCoinUSDT')+'fake-secret-123')
        return httpx.Response(200,json={'code':0,'data':{'available':'12.34'}},request=httpx.Request('GET',url))
    monkeypatch.setattr(httpx.Client,'get',get)
    assert store.balance('alice')['available_usdt']=='12.34'
    assert store.status('alice')['exchange_verified']
    store.save(store.issue('alice','connect'),'different-key','different-secret')
    assert not store.status('alice')['exchange_verified']
    store.disconnect('alice')
    assert not store.status('alice')['exchange_verified']

def seed(store,id,ts=100):
    store.db.execute('INSERT INTO research_positions(id,account_id,symbol,side,entry_ts,entry,qty,entry_fee,stop,target,expires) VALUES(?,?,?,?,?,?,?,?,?,?,?)',(id,'a'*64,'BITUNIX:'+id+'USDT','long',ts,100,1,0,97,106,10000))
    store.db.commit()

def signals(store): return [json.loads(r['snapshot']) for r in store.db.execute('SELECT snapshot FROM live_shadow_signals ORDER BY position_id')]

def test_shadow_limits_idempotency_and_pause(store):
    store.configure('alice','a'*64,100,1,3,1,5)
    seed(store,'one'); seed(store,'two')
    assert scan(store,now=110,quote_provider=lambda symbol: {"bid":100,"ask":100,"ts":110},contracts={x+'USDT':CONTRACT for x in ('one','two','three')})==2
    assert sorted(s['status'] for s in signals(store))==['hypothetical_sized','position_limit']
    assert scan(store,now=111,quote_provider=lambda symbol: {"bid":100,"ask":100,"ts":111},contracts={x+'USDT':CONTRACT for x in ('one','two','three')})==0
    store.pause('alice');seed(store,'three')
    assert scan(store,now=112,quote_provider=lambda symbol: {"bid":100,"ask":100,"ts":112},contracts={x+'USDT':CONTRACT for x in ('one','two','three')})==0
    assert diagnostics(store,now=112)['signals']==2

def test_shadow_loss_budget_and_settlement(store):
    store.configure('alice','a'*64,100,1,3,5,1)
    seed(store,'one');seed(store,'two')
    scan(store,now=110,quote_provider=lambda symbol: {"bid":100,"ask":100,"ts":110},contracts={x+'USDT':CONTRACT for x in ('one','two','three')})
    assert sorted(s['status'] for s in signals(store))==['daily_loss_limit','hypothetical_sized']
    store.db.execute('UPDATE research_positions SET exit_ts=115,exit_price=90 WHERE id=?',('one',));store.db.commit()
    assert risk_usage(store.db,'alice',120)['positions']==1
    scan(store,now=120,quote_provider=lambda symbol: {'bid':90,'ask':90,'ts':120})
    used=risk_usage(store.db,'alice',120)
    assert used['positions']==0 and used['daily_loss']>1
    seed(store,'three',120)
    scan(store,now=121,quote_provider=lambda symbol: {"bid":100,"ask":100,"ts":121},contracts={x+'USDT':CONTRACT for x in ('one','two','three')})
    assert next(s for s in signals(store) if s['entry_ts']==120)['status']=='daily_loss_limit'

def test_evolution_uses_latest_forward_not_backtest():
    memory={'strategies':[{'id':'a','definition':json.dumps(SPEC),'hypothesis':'test'}],'evidence':[]}
    for id,end,phase,n,exp in [('old',10,'forward',50,2),('new',20,'forward',30,-1),('back',30,'backtest',500,100)]:
        memory['evidence'].append({'id':id,'strategy_id':'a','phase':phase,'start_ts':0,'end_ts':end,'metrics':json.dumps({'closed':n,'expectancy_usd':exp,'profit_factor':2})})
    failed,qualified,context=evolution_context(memory)
    assert failed==['a'] and not qualified and context['a']['evidence_id']=='new'
    assert mutation_changes(SPEC,{**SPEC,'target_pct':.08},'Test a larger target after the observed low payoff')==['target_pct']
    with pytest.raises(ValueError): mutation_changes(SPEC,SPEC,'No actual change in specification')
    with pytest.raises(ValueError): mutation_changes(SPEC,{**SPEC,'target_pct':.08},'guess')

def test_rejection_logging_is_rate_limited(tmp_path,caplog):
    from universal import UniversalLedger
    ledger=UniversalLedger(str(tmp_path/'ledger.db'))
    account='b'*64
    ledger.account(account)
    try:
        caplog.set_level('INFO')
        assert ledger.open('seed',account,'BITUNIX:ETHUSDT','long',100,100,1,0,97,106,10000,{'daily_max':1}) is True
        for i in range(5):
            assert ledger.open(str(i),account,'BITUNIX:BTCUSDT','long',101+i,100,1,0,97,106,10000,{'daily_max':1}) is False
        entries=[r for r in caplog.records if 'reason=daily_limit' in r.getMessage()]
        assert len(entries)==1
    finally:
        ledger.db.close()

def test_generation_rejects_ai_mutations_and_preserves_forward_evidence(store,monkeypatch):
    from factory import Factory
    from architect import generate
    import httpx
    path=store.db.execute('PRAGMA database_list').fetchone()['file']
    f=Factory(path)
    parent=f.register({**SPEC,'execution':{'daily_max':3}},'Parent hypothesis')
    evidence=f.evidence(parent,'forward',0,100,{'closed':30,'expectancy_usd':-1,'profit_factor':.5})
    f.db.close()
    monkeypatch.setenv('OPENAI_API_KEY','test');monkeypatch.setenv('STRATEGY_MODEL','test')
    def post(url,**kw):
        prompt=json.loads(kw['json']['messages'][1]['content'])
        assert prompt['parent_context']=={}
        assert prompt['research_plan']['failed_parents']==[]
        candidate={'spec':{**SPEC,'target_pct':.08},'hypothesis':'Test higher payoff','parent_id':parent,'mutation_rationale':'Observed negative expectancy; test larger reward while retaining the trigger.'}
        return httpx.Response(200,json={'choices':[{'message':{'content':json.dumps({'candidates':[candidate]})}}]},request=httpx.Request('POST',url))
    monkeypatch.setattr(httpx,'post',post)
    result=generate(path,'test',{'count':1})
    assert result['allocation']['failed_mutations']==0
    assert result['accepted_ids']==[]
    assert result['rejected']>0
    assert any('AI strategy mutations disabled' in reason for reason in result['rejection_reasons'])
    assert store.db.execute('SELECT * FROM strategy_mutations').fetchone() is None
    assert store.db.execute('SELECT id FROM strategy_evidence WHERE id=?',(evidence,)).fetchone()['id']==evidence
    assert store.db.execute('SELECT COUNT(*) FROM strategy_registry WHERE parent_id=?',(parent,)).fetchone()[0]==0

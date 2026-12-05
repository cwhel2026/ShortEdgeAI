"""Real PostgreSQL checks, enabled in CI. Never points at production."""
import os
import uuid
from urllib.parse import urlsplit,urlunsplit,parse_qsl,urlencode,quote
import pytest

@pytest.fixture
def pg_path():
    url=os.environ.get('TEST_DATABASE_URL')
    if not url:pytest.skip('TEST_DATABASE_URL not configured')
    import psycopg
    from psycopg import sql
    schema='test_'+uuid.uuid4().hex
    with psycopg.connect(url,autocommit=True) as admin:
        admin.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
        parts=urlsplit(url);query=dict(parse_qsl(parts.query));query['options']='-c search_path='+schema
        try:yield urlunsplit((*parts[:3],urlencode(query,quote_via=quote),parts.fragment))
        finally:admin.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))

def test_postgres_transactions_and_ledger(pg_path):
    from universal import UniversalLedger
    from jobs import Jobs
    from operations import initialize,overview
    initialize(pg_path)
    l=UniversalLedger(pg_path);l.account('a')
    with pytest.raises(RuntimeError):
        with l.db:
            assert l.open('p','a','BTC','long',1,100,1,1,90,110,100)
            raise RuntimeError('crash')
    assert not l.db.execute('SELECT * FROM research_positions').fetchone()
    assert l.open('p','a','BTC','long',1,100,1,1,90,110,100)
    assert l.exit('p','partial',2,110,.4,0,'partial',.4)
    assert l.close('p',3,110,.6,0,'target')
    assert l.db.execute('SELECT balance FROM research_accounts').fetchone()[0]==pytest.approx(10008)
    q=Jobs(pg_path);q.enqueue('job','replay',{})
    job=q.claim('replay');q.finish(job,{'ok':True});q.db.close()
    assert overview(pg_path)['counts']['closed_positions']==1
    l.db.close()

def test_postgres_concurrent_claim(pg_path):
    from jobs import Jobs
    from concurrent.futures import ThreadPoolExecutor
    q=Jobs(pg_path);q.enqueue('one','replay',{});q.db.close()
    def claim(i):
        q=Jobs(pg_path)
        try:return q.claim('replay')
        finally:q.db.close()
    with ThreadPoolExecutor(4) as p:assert sum(x is not None for x in p.map(claim,range(4)))==1

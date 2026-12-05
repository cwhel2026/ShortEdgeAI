"""Durable, leased paper-research work. Atomic claims on SQLite and PostgreSQL."""
import json
import time
import uuid
from storage import connect

STYLES = ('scalp', 'intraday', 'swing')

def style(spec):
    return 'scalp' if spec['hold_seconds'] <= 300 else 'intraday' if spec['hold_seconds'] <= 14400 else 'swing'

class Jobs:
    def __init__(self, path):
        self.db = connect(path)
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS research_jobs(
          id TEXT PRIMARY KEY, kind TEXT NOT NULL, style TEXT NOT NULL,
          payload TEXT NOT NULL, status TEXT NOT NULL, created REAL NOT NULL,
          updated REAL NOT NULL, owner TEXT, lease_until REAL NOT NULL DEFAULT 0,
          attempts INTEGER NOT NULL DEFAULT 0, progress REAL NOT NULL DEFAULT 0,
          detail TEXT, available REAL NOT NULL DEFAULT 0);
        CREATE INDEX IF NOT EXISTS research_job_claim ON research_jobs(kind,status,style,available,created);
        CREATE TABLE IF NOT EXISTS research_dispatch(id INTEGER PRIMARY KEY, turn INTEGER NOT NULL);
        INSERT INTO research_dispatch VALUES(1,0) ON CONFLICT DO NOTHING;
        ''')
        self.db.commit()

    def enqueue(self, key, kind, payload, category='intraday', now=None):
        now = time.time() if now is None else now
        with self.db:
            cur = self.db.execute('''INSERT INTO research_jobs(id,kind,style,payload,status,created,updated)
              VALUES(?,?,?,?, 'queued',?,?) ON CONFLICT DO NOTHING''',
              (key, kind, category, json.dumps(payload, allow_nan=False), now, now))
        return cur.rowcount == 1

    def claim(self, kind, now=None, lease=300, max_attempts=3):
        now = time.time() if now is None else now
        with self.db:
            # Serialize selection, not the expensive work; account/job locks have a consistent order.
            self.db.execute('UPDATE research_dispatch SET turn=turn+1 WHERE id=1')
            turn = self.db.execute('SELECT turn FROM research_dispatch WHERE id=1').fetchone()[0]
            self.db.execute("UPDATE research_jobs SET status='failed',detail='Retry limit exhausted',updated=? WHERE status='running' AND lease_until<? AND attempts>=?", (now,now,max_attempts))
            for category in STYLES[turn % 3:] + STYLES[:turn % 3]:
                row = self.db.execute('''SELECT * FROM research_jobs WHERE kind=? AND style=?
                  AND attempts<? AND available<=? AND (status='queued' OR (status='running' AND lease_until<?))
                  ORDER BY created,id LIMIT 1''', (kind,category,max_attempts,now,now)).fetchone()
                if row:
                    owner = uuid.uuid4().hex
                    self.db.execute("UPDATE research_jobs SET status='running',owner=?,lease_until=?,attempts=attempts+1,updated=? WHERE id=?", (owner,now+lease,now,row['id']))
                    return {**dict(row), 'owner':owner, 'payload':json.loads(row['payload']), 'attempts':row['attempts']+1}
        return None

    def heartbeat(self, job, progress=None, detail=None, now=None, lease=300):
        now = time.time() if now is None else now
        with self.db:
            cur = self.db.execute('''UPDATE research_jobs SET updated=?,lease_until=?,progress=coalesce(?,progress),detail=coalesce(?,detail)
              WHERE id=? AND owner=? AND status='running' AND lease_until>=?''',
              (now,now+lease,progress,detail,job['id'],job['owner'],now))
        if cur.rowcount != 1:
            raise RuntimeError('Research lease lost')

    def finish(self, job, result, error=False, now=None):
        now = time.time() if now is None else now
        status = ('queued' if job['attempts'] < 3 else 'failed') if error else 'complete'
        with self.db:
            cur = self.db.execute('''UPDATE research_jobs SET status=?,detail=?,updated=?,available=?,progress=?,owner=NULL
              WHERE id=? AND owner=? AND status='running' AND lease_until>=?''',
              (status,json.dumps(result,allow_nan=False),now,now+30*job['attempts'] if error else now,0 if error else 1,job['id'],job['owner'],now))
        if cur.rowcount != 1:
            raise RuntimeError('Research lease lost')

    def list(self, limit=100):
        return [dict(r) for r in self.db.execute('SELECT * FROM research_jobs ORDER BY updated DESC,id LIMIT ?', (limit,))]

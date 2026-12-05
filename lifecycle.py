"""Explicit paper lifecycle. Removing entry permission does not close positions."""
import json
import time
from storage import connect
STATES={'generated','awaiting_screening','screening','awaiting_backtest','backtesting','validation','rejected','qualified','forward_testing','under_observation','paused','retired','archived'}
VERSION='execution-2-validation-2'

class Lifecycle:
    def __init__(self,path):
        self.db=connect(path)
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS strategy_lifecycle(id TEXT PRIMARY KEY,status TEXT NOT NULL,reason TEXT NOT NULL,version TEXT NOT NULL,updated REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS lifecycle_events(id TEXT NOT NULL,status TEXT NOT NULL,reason TEXT NOT NULL,version TEXT NOT NULL,ts REAL NOT NULL);
        ''')
        self.db.commit()

    def set(self,id,status,reason,now=None):
        if status not in STATES: raise ValueError('Invalid lifecycle status')
        now=time.time() if now is None else now
        with self.db:
            self.db.execute('INSERT INTO strategy_lifecycle VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET status=excluded.status,reason=excluded.reason,version=excluded.version,updated=excluded.updated',(id,status,reason,VERSION,now))
            self.db.execute('INSERT INTO lifecycle_events VALUES(?,?,?,?,?)',(id,status,reason,VERSION,now))
            if status in {'paused','retired','archived','rejected','under_observation'}:
                self.db.execute('DELETE FROM dynamic_active WHERE id=?',(id,))
                self.db.execute('DELETE FROM dynamic_pending WHERE account_id=?',(id,))

    def review(self):
        from feedback import metrics
        decisions=[]
        for row in self.db.execute('SELECT id FROM dynamic_active').fetchall():
            positions=self.db.execute('SELECT * FROM research_positions WHERE account_id=? AND exit_ts IS NOT NULL ORDER BY exit_ts DESC LIMIT 100',(row[0],)).fetchall()
            m=metrics(positions)
            if m['closed']>=50 and m['expectancy_usd']<0 and m['profit_factor'] is not None and m['profit_factor']<.8:
                self.set(row[0],'under_observation','Last 100 or fewer closed trades: negative expectancy and profit factor below 0.8')
                decisions.append(row[0])
        return decisions

    def revalidate_versions(self):
        rows=self.db.execute("SELECT a.id,a.definition FROM dynamic_active a LEFT JOIN strategy_lifecycle l ON l.id=a.id WHERE l.version IS NULL OR l.version!=?",(VERSION,)).fetchall()
        for r in rows:
            with self.db:
                self.db.execute('INSERT INTO position_management VALUES(?,?) ON CONFLICT DO NOTHING',(r['id'],r['definition']))
            self.set(r['id'],'paused','Execution/validation version changed; revalidation required')
        return len(rows)

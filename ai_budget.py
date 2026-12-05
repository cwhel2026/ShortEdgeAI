"""Conservative pre-call reservations. Unknown usage remains charged at its cap."""
import datetime
import math
import os
from storage import connect

class BudgetExceeded(ValueError):
    pass

class Budget:
    def __init__(self,path):
        self.db=connect(path)
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS ai_budget_lock(id INTEGER PRIMARY KEY);
        INSERT INTO ai_budget_lock VALUES(1) ON CONFLICT DO NOTHING;
        CREATE TABLE IF NOT EXISTS ai_usage(id TEXT PRIMARY KEY,day TEXT NOT NULL,model TEXT NOT NULL,
          reserved_usd REAL NOT NULL,actual_usd REAL,input_tokens INTEGER,output_tokens INTEGER,
          input_rate REAL NOT NULL,output_rate REAL NOT NULL,status TEXT NOT NULL);
        ''')
        self.db.commit()

    def reserve(self,key,model,input_bound,output_bound,day=None):
        # Rates must be supplied for the selected model. No guessed vendor pricing.
        rates=[float(os.environ[k]) for k in ('AI_INPUT_USD_PER_MILLION','AI_OUTPUT_USD_PER_MILLION')]
        fx=float(os.environ.get('AI_GBP_USD','1.30'))  # configurable planning assumption, not a live FX quote
        cap=float(os.environ.get('AI_DAILY_BUDGET_GBP','1'))*fx
        if not all(math.isfinite(x) and x>0 for x in [*rates,fx,cap]):
            raise ValueError('Invalid AI budget configuration')
        estimate=(input_bound*rates[0]+output_bound*rates[1])/1e6
        day=day or datetime.datetime.now(datetime.timezone.utc).date().isoformat()
        with self.db:
            self.db.execute('UPDATE ai_budget_lock SET id=id WHERE id=1')
            spent=self.db.execute('SELECT coalesce(sum(coalesce(actual_usd,reserved_usd)),0) FROM ai_usage WHERE day=?',(day,)).fetchone()[0]
            if spent+estimate>cap:
                raise BudgetExceeded('Daily budget cannot cover maximum request cost')
            cur=self.db.execute("INSERT INTO ai_usage VALUES(?,?,?,?,NULL,NULL,NULL,?,?,'reserved') ON CONFLICT DO NOTHING",(key,day,model,estimate,*rates))
            if cur.rowcount!=1:
                raise BudgetExceeded('AI request already reserved; refusing duplicate billing')
        return estimate

    def settle(self,key,usage):
        incoming,outgoing=usage.get('prompt_tokens'),usage.get('completion_tokens')
        if type(incoming) is not int or type(outgoing) is not int or min(incoming,outgoing)<0:
            return  # retain full reservation after ambiguous response
        with self.db:
            row=self.db.execute('SELECT * FROM ai_usage WHERE id=?',(key,)).fetchone()
            cost=(incoming*row['input_rate']+outgoing*row['output_rate'])/1e6
            self.db.execute("UPDATE ai_usage SET actual_usd=?,input_tokens=?,output_tokens=?,status='settled' WHERE id=?",(cost,incoming,outgoing,key))

    def report(self):
        return [dict(r) for r in self.db.execute('''SELECT substr(day,1,7) AS month,model,
          sum(coalesce(actual_usd,reserved_usd)) AS charged_or_reserved_usd,
          sum(input_tokens) AS input_tokens,sum(output_tokens) AS output_tokens,count(*) AS requests
          FROM ai_usage GROUP BY substr(day,1,7),model ORDER BY month DESC''')]

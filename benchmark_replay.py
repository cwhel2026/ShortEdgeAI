"""Reproducible synthetic throughput benchmark, NOT evidence of trading performance."""
import json
import math
import resource
import time
from concurrent.futures import ThreadPoolExecutor,ProcessPoolExecutor
from validation import evaluate
SPEC={'direction':'long','entries':{'long':[{'feature':'rsi','frame':5,'op':'<','value':30}]},'stop_pct':.01,'target_pct':.02,'hold_seconds':60}
def workload(seed):
    rows=({'symbol':'BTCUSDT','ts':i*1.,'price':100+math.sin(i/15+seed),'size':1.,'aggressor':'buy' if i%2 else 'sell'} for i in range(6000))
    r=evaluate(rows,'benchmark',SPEC,200,6000)
    return {'ticks':r['diagnostics']['ticks'],'seconds':r['diagnostics']['seconds'],'peak_rss_kib':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}
def main():
    results={}
    for name,pool in [('serial',None),('threads',ThreadPoolExecutor),('processes',ProcessPoolExecutor)]:
        start=time.perf_counter()
        if pool:
            with pool(2) as executor:r=list(executor.map(workload,range(2)))
        else:r=[workload(i) for i in range(2)]
        elapsed=time.perf_counter()-start
        results[name]={'wall_seconds':round(elapsed,3),'ticks_per_second':round(sum(x['ticks'] for x in r)/elapsed,1),'workers':r}
    print(json.dumps({'synthetic':True,'candidates':2,'ticks_per_candidate':6000,'results':results},indent=2))
if __name__=='__main__':main()

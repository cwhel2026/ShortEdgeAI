"""Descriptive uncertainty; correlated samples are never labelled independent evidence."""
import math
import random
import statistics
from statistics import NormalDist

def diagnostics(daily, trials=1, simulations=1000):
    n=len(daily)
    result={'days':n,'trials':trials,'confidence':None,'sharpe':None,'sortino':None,'lower_mean':None}
    if n<20:
        result['reason']='insufficient_calendar_days'
        return result
    sd=statistics.stdev(daily)
    mean=statistics.mean(daily)
    downside=math.sqrt(sum(min(0,x)**2 for x in daily)/n)
    # Daily dollar P&L normalized by fixed starting capital, not an equity-return Sharpe.
    result['sharpe']=mean/sd*math.sqrt(365) if sd else None
    result['sortino']=mean/downside*math.sqrt(365) if downside else None
    rng=random.Random(1234)
    block=max(2,int(math.sqrt(n)))
    means=[]
    for _ in range(simulations):
        sample=[]
        while len(sample)<n:
            start=rng.randrange(n)
            sample.extend(daily[(start+i)%n] for i in range(block))
        means.append(statistics.mean(sample[:n]))
    means.sort()
    # Bonferroni normal bound is additionally required; bootstrap tails alone have
    # insufficient resolution for large research programmes.
    z=NormalDist().inv_cdf(1-.05/max(1,trials))
    result.update(confidence=.95,block_length=block,bootstrap_interval=[means[int(.025*simulations)],means[int(.975*simulations)]],lower_mean=min(means[int(.05*simulations)],mean-z*sd/math.sqrt(n)),method='circular_block_bootstrap_and_bonferroni_normal_bound',caveat='Daily P&L assumptions; not a guarantee, serial dependence may persist.')
    return result

def qualify(train,holdout,folds,trials):
    reasons=[]
    for name,m in [('exploratory',train),('final',holdout)]:
        if m['closed']<50: reasons.append(name+':insufficient_trades')
        if m['open']: reasons.append(name+':unresolved_positions')
        if (m.get('expectancy_usd') or 0)<=0: reasons.append(name+':nonpositive_expectancy')
        r=m['robustness']
        if r['symbols_traded']<3: reasons.append(name+':insufficient_market_diversity')
        if (r['largest_positive_symbol_share'] or 0)>.75: reasons.append(name+':concentrated_profit')
        stat=diagnostics(r['daily_pnl'],trials)
        m['statistical_validation']=stat
        if stat['lower_mean'] is None or stat['lower_mean']<=0: reasons.append(name+':uncertain_daily_expectancy')
    if len(folds)<3 or any(x['closed']<10 or (x['expectancy_usd'] or 0)<=0 for x in folds): reasons.append('unstable_walk_forward_windows')
    return reasons

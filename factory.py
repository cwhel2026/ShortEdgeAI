"""Validated strategy hypotheses; registration does not authorize execution."""
import hashlib
import json
import math
import time
from storage import connect

FEATURES={"sma","ema","atr","macd","vwap","obv","bull_ob_active","bear_ob_active","bull_ob_mitigation","bear_ob_mitigation","bull_fvg_retest","bear_fvg_retest","bull_fvg_active","bear_fvg_active","discount_zone","premium_zone","choch_bull","choch_bear","body_range_ratio","swing_high_distance","swing_low_distance","swing_trend","bull_flow_divergence","bear_flow_divergence","rsi","return_pct","volume_ratio","ema_distance","volatility","cvd_imbalance","bull_fvg_pct","bear_fvg_pct","resistance_distance","support_distance","breakout_pct","bos_bull","bos_bear","equal_highs","equal_lows","stochastic","zscore","bollinger_width","vwap_distance","obv_change","macd_pct","fib_retracement","bull_sweep","bear_sweep","range_position","bear_breakout_pct","body_pct","upper_wick_ratio","lower_wick_ratio","atr_pct","bull_engulfing","bear_engulfing","inside_bar","funding_rate","book_imbalance"}
OPS={">",">=","<","<="}
FRAMES={5,15,30,60,300,900,3600,14400,86400}

def validate(spec):
    if set(spec)-{"management","risk","execution"} not in ({"direction","entries","stop_pct","target_pct","hold_seconds"},{"direction","entries","stop_pct","target_pct","hold_seconds","sequence","sequence_timeout"}):
        raise ValueError("Unexpected strategy fields")
    direction=spec["direction"]
    if direction not in ("long","short","both"):
        raise ValueError("Invalid direction")
    expected={"long","short"} if direction=="both" else {direction}
    if set(spec["entries"])!=expected:
        raise ValueError("Entry rules must match direction")
    groups=list(spec["entries"].values())
    if "sequence" in spec:
        if set(spec["sequence"])!=expected or type(spec["sequence_timeout"]) is not int or not 5<=spec["sequence_timeout"]<=86400:
            raise ValueError("Invalid sequence")
        for stages in spec["sequence"].values():
            if not isinstance(stages,list) or not 1<=len(stages)<=8:
                raise ValueError("Invalid stages")
            groups.extend(stages)
    for rules in groups:
        if not isinstance(rules,list) or not 1<=len(rules)<=20:
            raise ValueError("Invalid rule count")
        for rule in rules:
            if set(rule)!={"feature","frame","op","value"} or rule["feature"] not in FEATURES or (type(rule["frame"]) is not int or rule["frame"] not in FRAMES) or rule["op"] not in OPS:
                raise ValueError("Unsupported rule")
            if type(rule["value"]) not in (int,float) or not math.isfinite(rule["value"]):
                raise ValueError("Invalid threshold")
    for key in ("stop_pct","target_pct"):
        if type(spec[key]) not in (int,float) or not 0<spec[key]<1:
            raise ValueError("Invalid risk parameter")
    if type(spec["hold_seconds"]) is not int or not 5<=spec["hold_seconds"]<=86400:
        raise ValueError("Invalid hold")
    management=spec.get("management",{})
    if not isinstance(management,dict) or set(management)-{"trail_pct","breakeven_trigger_pct","atr_frame","atr_stop_multiple","atr_target_multiple","take_profits"}:
        raise ValueError("Invalid management")
    atr_keys={"atr_frame","atr_stop_multiple","atr_target_multiple"}
    if atr_keys & set(management):
        if not atr_keys <= set(management) or type(management["atr_frame"]) is not int or management["atr_frame"] not in FRAMES:
            raise ValueError("Invalid ATR configuration")
        for key in ("atr_stop_multiple","atr_target_multiple"):
            value=management[key]
            if type(value) not in (int,float) or not .1<=value<=10:
                raise ValueError("Invalid ATR multiple")
    for key,value in management.items():
        if key in atr_keys or key=='take_profits': continue
        if type(value) not in (int,float) or not 0<value<1:
            raise ValueError("Invalid management fraction")
    levels=management.get('take_profits',[])
    if not isinstance(levels,list) or len(levels)>5: raise ValueError('Invalid take profits')
    previous=total=0
    for level in levels:
        if not isinstance(level,dict) or set(level)!={'at_pct','fraction'}: raise ValueError('Invalid take profit level')
        at,fraction=level['at_pct'],level['fraction']
        if type(at) not in (float,int) or type(fraction) not in (float,int) or not previous<at<spec['target_pct'] or not 0<fraction<1: raise ValueError('Invalid take profit level')
        previous=at
        total+=fraction
    if total>=1: raise ValueError('Partial exits must leave a remainder')
    risk=spec.get('risk',{})
    bounds={'max_positions':(1,1000),'cooldown':(0,86400),'risk_fraction':(0,.05),'max_drawdown':(.001,.99)}
    execution=spec.get('execution',{})
    exec_bounds={'latency_seconds':(0,30),'signal_expiry_seconds':(.01,60),'slippage_bps':(0,100),'spread_bps':(0,100),'fee_bps':(0,100),'max_adverse_pct':(0,.1),'max_participation':(.001,1)}
    for config,limits in ((risk,bounds),(execution,exec_bounds)):
        if not isinstance(config,dict) or set(config)-set(limits): raise ValueError('Invalid execution/risk fields')
        for key,value in config.items():
            if type(value) not in (int,float) or not limits[key][0]<=value<=limits[key][1]: raise ValueError('Invalid execution/risk value')
    if 'max_positions' in risk and type(risk['max_positions']) is not int: raise ValueError('Integer max positions required')
    return spec

def canonical(spec):
    validate(spec)
    normalized=json.loads(json.dumps(spec))
    for side,rules in normalized["entries"].items():
        for rule in rules:
            rule["value"]=float(rule["value"])
        normalized["entries"][side]=sorted(rules,key=lambda r:json.dumps(r,sort_keys=True))
    for stages in normalized.get("sequence",{}).values():
        for rules in stages:
            for rule in rules: rule["value"]=float(rule["value"])
            rules.sort(key=lambda r:json.dumps(r,sort_keys=True))
    for key in ("stop_pct","target_pct"):
        normalized[key]=float(normalized[key])
    return json.dumps(normalized,sort_keys=True,separators=(",",":"))

class Factory:
    def __init__(self,path):
        self.db=connect(path)
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS strategy_registry(
            id TEXT PRIMARY KEY, parent_id TEXT REFERENCES strategy_registry(id),
            definition TEXT NOT NULL, hypothesis TEXT NOT NULL, created_ts REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS strategy_evidence(
            id TEXT PRIMARY KEY, strategy_id TEXT NOT NULL REFERENCES strategy_registry(id),
            phase TEXT NOT NULL, start_ts REAL NOT NULL, end_ts REAL NOT NULL,
            metrics TEXT NOT NULL);
        """)
        self.db.commit()
    def register(self,spec,hypothesis,parent_id=None):
        body=canonical(spec)
        id=hashlib.sha256(body.encode()).hexdigest()
        if not hypothesis.strip():
            raise ValueError("Research hypothesis required")
        with self.db:
            self.db.execute("INSERT INTO strategy_registry VALUES(?,?,?,?,?) ON CONFLICT(id) DO NOTHING",
                (id,parent_id,body,hypothesis,time.time()))
        return id
    def near_duplicate(self,spec):
        # Same logical rule tree with only small numeric perturbations is not a new hypothesis.
        def shape(value):
            if isinstance(value,dict): return {k:shape(v) for k,v in sorted(value.items())}
            if isinstance(value,list): return [shape(v) for v in value]
            if type(value) in (int,float): return round(float(value),1-int(math.floor(math.log10(abs(value))))) if value else 0
            return value
        fingerprint=json.dumps(shape(json.loads(canonical(spec))),sort_keys=True)
        for row in self.db.execute('SELECT definition FROM strategy_registry'):
            if json.dumps(shape(json.loads(row[0])),sort_keys=True)==fingerprint: return True
        return False

    def evidence(self,strategy_id,phase,start,end,metrics):
        if phase not in ("screen","backtest","holdout","forward") or not math.isfinite(start) or not math.isfinite(end) or end<=start:
            raise ValueError("Invalid evaluation window")
        body=json.dumps(metrics,sort_keys=True,allow_nan=False)
        id=hashlib.sha256(json.dumps([strategy_id,phase,start,end,body]).encode()).hexdigest()
        with self.db:
            self.db.execute("INSERT INTO strategy_evidence VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING",
                (id,strategy_id,phase,start,end,body))
        return id
    def research_memory(self):
        return {"strategies":[dict(r) for r in self.db.execute("SELECT * FROM strategy_registry ORDER BY created_ts DESC,id LIMIT 50")],
                "evidence":[dict(r) for r in self.db.execute("SELECT * FROM strategy_evidence WHERE phase!='holdout' ORDER BY end_ts DESC,id LIMIT 100")]}

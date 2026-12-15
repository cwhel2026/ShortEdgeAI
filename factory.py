"""Validated strategy hypotheses; registration does not authorize execution."""
import hashlib
import json
import math
import time
from storage import connect

FEATURES={"bull_ob_active","bear_ob_active","bull_ob_mitigation","bear_ob_mitigation","bull_fvg_retest","bear_fvg_retest","bull_fvg_active","bear_fvg_active","discount_zone","premium_zone","choch_bull","choch_bear","body_range_ratio","swing_high_distance","swing_low_distance","swing_trend","bull_flow_divergence","bear_flow_divergence","rsi","return_pct","volume_ratio","ema_distance","volatility","cvd_imbalance","bull_fvg_pct","bear_fvg_pct","resistance_distance","support_distance","breakout_pct","bos_bull","bos_bear","equal_highs","equal_lows","stochastic","zscore","bollinger_width","vwap_distance","obv_change","macd_pct","fib_retracement","bull_sweep","bear_sweep","range_position","bear_breakout_pct","body_pct","upper_wick_ratio","lower_wick_ratio","atr_pct","bull_engulfing","bear_engulfing","inside_bar","funding_rate","book_imbalance","volatility_expansion_ratio","trend_efficiency","london_or_high_distance_pct","london_or_low_distance_pct","new_york_or_high_distance_pct","new_york_or_low_distance_pct"}
OPS={">",">=","<","<="}
FRAMES={5,15,30,60,300,900,3600,14400,86400}

def validate_execution(config):
    allowed={"daily_max","cooldown","one_per_day","leverage","risk_pct","max_positions","market","pricing","daily_loss_pct","pump_target"}
    if not isinstance(config,dict) or set(config)-allowed:
        raise ValueError("Invalid execution configuration")
    # daily_max=0 is the explicit unlimited/24-7 mode. Other limits remain
    # bounded so an accidental configuration cannot create an unbounded loop.
    for key,low,high in (("daily_max",0,30),("cooldown",0,86400),("leverage",1,20),("max_positions",1,10)):
        if key in config and (type(config[key]) is not int or not low<=config[key]<=high):
            raise ValueError("Invalid "+key)
    if "one_per_day" in config and type(config["one_per_day"]) is not bool:
        raise ValueError("Invalid duplicate restriction")
    if "risk_pct" in config and (type(config["risk_pct"]) not in (int,float) or not .005<=config["risk_pct"]<=.05):
        raise ValueError("Invalid risk percentage")
    if "daily_loss_pct" in config and (
        type(config["daily_loss_pct"]) not in (int, float) or not 1 <= config["daily_loss_pct"] <= 50
    ):
        raise ValueError("Invalid daily loss percentage")
    if config.get("market","all") not in ("all","gainers10","gainers25","gainers50","losers25","volume50","pump_swings"):
        raise ValueError("Invalid market selection")
    if config.get("pricing","signal") not in ("signal","bitunix"):
        raise ValueError("Invalid pricing mode")
    if config.get("pump_target","fixed") not in ("fixed","half_retrace"):
        raise ValueError("Invalid pump target mode")
    return config

def validate(spec):
    if not isinstance(spec,dict): raise ValueError("Strategy must be an object")
    validate_execution(spec.get("execution",{}))
    if set(spec)-{"management","hold_seconds","execution","reverse_of"} not in ({"direction","entries","stop_pct","target_pct"},{"direction","entries","stop_pct","target_pct","sequence","sequence_timeout"}):
        raise ValueError("Unexpected strategy fields")
    if "reverse_of" in spec and (not isinstance(spec["reverse_of"],str) or len(spec["reverse_of"])!=64 or any(x not in "0123456789abcdef" for x in spec["reverse_of"])): raise ValueError("Invalid reverse parent")
    direction=spec["direction"]
    if spec.get("execution",{}).get("market")=="pump_swings" and (direction!="short" or spec.get("execution",{}).get("leverage")!=5):
        raise ValueError("Pump swing strategies must be short-only at 5x leverage")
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
            if not isinstance(rule,dict) or set(rule)!={"feature","frame","op","value"} or not isinstance(rule["feature"],str) or type(rule["frame"]) is not int or not isinstance(rule["op"],str) or rule["feature"] not in FEATURES or rule["frame"] not in FRAMES or rule["op"] not in OPS:
                raise ValueError("Unsupported rule")
            if "_or_" in rule["feature"] and rule["frame"]!=300:
                raise ValueError("Session opening-range features require five-minute bars")
            if type(rule["value"]) not in (int,float) or not math.isfinite(rule["value"]):
                raise ValueError("Invalid threshold")
    for key in ("stop_pct","target_pct"):
        if type(spec[key]) not in (int,float) or not 0<spec[key]<1:
            raise ValueError("Invalid risk parameter")
    if spec.get("hold_seconds") is not None and (type(spec["hold_seconds"]) is not int or not 5<=spec["hold_seconds"]<=86400):
        raise ValueError("Invalid hold")
    management=spec.get("management",{})
    if not isinstance(management,dict) or set(management)-{"trail_pct","breakeven_trigger_pct","atr_frame","atr_stop_multiple","atr_target_multiple"}:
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
        if key in atr_keys: continue
        if type(value) not in (int,float) or not 0<value<1:
            raise ValueError("Invalid management fraction")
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

def ensure_schema(db):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS strategy_registry(
            id TEXT PRIMARY KEY, parent_id TEXT REFERENCES strategy_registry(id),
            definition TEXT NOT NULL, hypothesis TEXT NOT NULL, created_ts REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS strategy_evidence(
            id TEXT PRIMARY KEY, strategy_id TEXT NOT NULL REFERENCES strategy_registry(id),
            phase TEXT NOT NULL, start_ts REAL NOT NULL, end_ts REAL NOT NULL,
            metrics TEXT NOT NULL);
        """)
    db.commit()


class Factory:
    def __init__(self,path):
        self.db=connect(path)
        ensure_schema(self.db)
    def register(self,spec,hypothesis,parent_id=None):
        body=canonical(spec)
        id=hashlib.sha256(body.encode()).hexdigest()
        if not hypothesis.strip():
            raise ValueError("Research hypothesis required")
        with self.db:
            self.db.execute("INSERT INTO strategy_registry VALUES(?,?,?,?,?) ON CONFLICT(id) DO NOTHING",
                (id,parent_id,body,hypothesis,time.time()))
        return id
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
        return {"strategies":[dict(r) for r in self.db.execute("SELECT * FROM strategy_registry ORDER BY created_ts,id")],
                "evidence":[dict(r) for r in self.db.execute("SELECT * FROM strategy_evidence ORDER BY end_ts,id")]}


def reverse_spec(spec,parent_id):
    validate(spec)
    result=json.loads(json.dumps(spec))
    opposite={"long":"short","short":"long","both":"both"}
    result["direction"]=opposite[result["direction"]]
    for key in ("entries","sequence"):
        if key in result: result[key]={opposite[side]:rules for side,rules in result[key].items()}
    # Owner's inverse contract: same signal, opposite side, original
    # target becomes the inverse stop and original stop the inverse target.
    # A trailing/breakeven stop would instead become a moving target on the
    # inverse side; the current executor cannot represent that exactly.
    management=result.get("management",{})
    if "trail_pct" in management or "breakeven_trigger_pct" in management:
        raise ValueError("Exact reversal of trailing/breakeven management is not supported; no strategy created")
    if result.get("execution",{}).get("market")=="pump_swings":
        raise ValueError("Exact reversal of dedicated short-only pump execution is not supported; no strategy created")
    result["stop_pct"],result["target_pct"]=result["target_pct"],result["stop_pct"]
    if "atr_stop_multiple" in management:
        management["atr_stop_multiple"],management["atr_target_multiple"]=management["atr_target_multiple"],management["atr_stop_multiple"]
    result["reverse_of"]=parent_id
    return validate(result)


def reverse_contract_status(parent,child,parent_id):
    """Compare stored immutable definitions; never modify or activate accounts."""
    try:
        expected=reverse_spec(parent,parent_id)
        fields=sorted(k for k in set(expected)|set(child) if expected.get(k)!=child.get(k))
        return {"status":"exact_inverse" if not fields else "legacy_mismatch",
                "different_fields":fields,"expected_stop_pct":expected["stop_pct"],
                "expected_target_pct":expected["target_pct"],
                "actual_stop_pct":child.get("stop_pct"),"actual_target_pct":child.get("target_pct")}
    except (ValueError,KeyError,TypeError) as exc:
        return {"status":"unsupported_exact_inverse","reason":str(exc)}

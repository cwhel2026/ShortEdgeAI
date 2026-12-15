"""Shared generation catalogue; does not register, activate or trade strategies."""
from collections import defaultdict
import operator

# Requirements are alternative features within each group. Every group must
# be represented for each configured side. They are not a profitability claim.
FAMILIES={
    "trend_pullback":("Trend pullback","Trend context, retracement and resumption.",
        (("ema_distance","swing_trend","macd_pct"),("rsi","fib_retracement","vwap_distance","bull_fvg_retest","bear_fvg_retest"),("return_pct","bull_engulfing","bear_engulfing","bos_bull","bos_bear","choch_bull","choch_bear"))),
    "breakout":("Breakout continuation","Range break with directional or volume confirmation.",
        (("breakout_pct","bear_breakout_pct","bos_bull","bos_bear"),("volume_ratio","body_range_ratio","return_pct"))),
    "compression":("Compression expansion","Contraction followed by a confirmed expansion; ordered stages required.",
        (("bollinger_width","volatility","inside_bar"),("breakout_pct","bear_breakout_pct","bos_bull","bos_bear"))),
    "liquidity_sweep":("Liquidity sweep","Sweep and rejection at a prior range extreme.",
        (("bull_sweep","bear_sweep"),("lower_wick_ratio","upper_wick_ratio","return_pct","bull_engulfing","bear_engulfing","choch_bull","choch_bear"))),
    "failed_breakout":("Failed breakout","Break followed by failure/reclaim; ordered stages required.",
        (("breakout_pct","bear_breakout_pct","bos_bull","bos_bear"),("bull_sweep","bear_sweep","choch_bull","choch_bear"))),
    "mean_reversion":("Range mean reversion","Overextension plus evidence of price rejection.",
        (("zscore","range_position","rsi","stochastic"),("return_pct","bull_engulfing","bear_engulfing","upper_wick_ratio","lower_wick_ratio","bull_sweep","bear_sweep"))),
    "vwap_reversion":("Rolling VWAP reversion","Distance from rolling VWAP plus a reversal trigger; not session VWAP.",
        (("vwap_distance",),("return_pct","bull_engulfing","bear_engulfing","bull_sweep","bear_sweep"))),
    "structure_retest":("Structure retest","FVG or order-block proxy retest with structural confirmation.",
        (("bull_fvg_retest","bear_fvg_retest","bull_ob_mitigation","bear_ob_mitigation"),("bos_bull","bos_bear","choch_bull","choch_bear","swing_trend"))),
    "flow_divergence":("Signed-volume divergence","Signed-volume proxy with independent price confirmation; not a footprint.",
        (("bull_flow_divergence","bear_flow_divergence","cvd_imbalance"),("return_pct","bull_sweep","bear_sweep","choch_bull","choch_bear","bull_engulfing","bear_engulfing"))),
    "volatility_expansion":("Adaptive volatility expansion","Recent normalized true range versus its earlier baseline, with directional breakout confirmation.",
        (("volatility_expansion_ratio",),("breakout_pct","bear_breakout_pct","bos_bull","bos_bear"))),
    "momentum":("Momentum continuation","Directional momentum with volume and trend context.",
        (("return_pct","macd_pct"),("volume_ratio",),("ema_distance","swing_trend","bos_bull","bos_bear"))),
}
SEQUENCED={"compression","failed_breakout"}
BINARY=set("bull_ob_active bear_ob_active bull_ob_mitigation bear_ob_mitigation bull_fvg_retest bear_fvg_retest bull_fvg_active bear_fvg_active discount_zone premium_zone choch_bull choch_bear bull_flow_divergence bear_flow_divergence bos_bull bos_bear equal_highs equal_lows bull_sweep bear_sweep bull_engulfing bear_engulfing inside_bar".split())
BOUNDS={k:(0,1) for k in ("fib_retracement","body_range_ratio","upper_wick_ratio","lower_wick_ratio")}
BOUNDS["volatility_expansion_ratio"]=(0,float("inf"))
BOUNDS.update({k:(0,100) for k in ("rsi","stochastic")})
BOUNDS.update({k:(-1,1) for k in ("cvd_imbalance","obv_change","swing_trend")})
OPS={">":operator.gt,">=":operator.ge,"<":operator.lt,"<=":operator.le}

def family_catalogue():
    return {k:{"name":name,"description":desc,"required_groups":[list(g) for g in groups],"sequence_required":k in SEQUENCED} for k,(name,desc,groups) in FAMILIES.items()}

def validate_family(family):
    if family is not None and (not isinstance(family,str) or family not in FAMILIES):
        raise ValueError("Unknown strategy family")
    return family

def _check_group(rules):
    grouped=defaultdict(list)
    for r in rules:
        grouped[r["feature"],r["frame"]].append(r)
    for (feature,frame),items in grouped.items():
        label=f"{feature}@{frame}"
        discrete=(0,1) if feature in BINARY else (-1,0,1) if feature=="swing_trend" else None
        if discrete is not None:
            if not any(all(OPS[r["op"]](x,r["value"]) for r in items) for x in discrete):
                raise ValueError("Impossible discrete rule: "+label)
            if all(all(OPS[r["op"]](x,r["value"]) for x in discrete) for x in discrete):
                raise ValueError("Nonselective discrete rule: "+label)
            continue
        lo,hi=BOUNDS.get(feature,(float("-inf"),float("inf")))
        lo_open=hi_open=False
        for r in items:
            n=r["value"];op=r["op"]
            if op in (">",">="):
                if n>lo:lo,lo_open=n,op==">"
                elif n==lo:lo_open=lo_open or op==">"
            else:
                if n<hi:hi,hi_open=n,op=="<"
                elif n==hi:hi_open=hi_open or op=="<"
        if lo>hi or (lo==hi and (lo_open or hi_open)):
            raise ValueError("Contradictory or out-of-domain rule: "+label)

def validate_design(spec,family=None):
    """New AI candidates only; never retroactively alter stored definitions."""
    from factory import validate
    validate(spec)
    validate_family(family)
    if spec.get("reverse_of"):
        raise ValueError("Original research candidates cannot declare reverse lineage")
    for side,entries in spec["entries"].items():
        stages=spec.get("sequence",{}).get(side,[])
        for rules in [entries,*stages]:
            _check_group(rules)
        if family is None:continue
        groups=FAMILIES[family][2]
        used={r["feature"] for rules in [entries,*stages] for r in rules}
        if any(not used.intersection(group) for group in groups):
            raise ValueError("Missing required feature group for "+family)
        if family in SEQUENCED:
            if not stages:raise ValueError("Family requires an ordered setup sequence")
            early={r["feature"] for stage in stages for r in stage}
            final={r["feature"] for r in entries}
            if not early.intersection(groups[0]) or not final.intersection(groups[1]):
                raise ValueError("Family requires setup before final confirmation")
    return spec

def family_menu():
    lines=["🧬 STRATEGY STUDIO","Choose a research family to design with Edge AI.","Paper forward tests only. Nothing is created until you confirm the draft.",""]
    rows=[]
    for key,(name,desc,_) in FAMILIES.items():
        lines.append(name+" · "+desc)
        rows.append(["Design: "+key])
    rows.append(["🏠 Main menu"])
    return "\n".join(lines),rows

def family_request(key):
    validate_family(key)
    name,description,_=FAMILIES[key]
    return ("Design a small batch of original "+name+" forward-paper strategies. "
            "Set generation_config.family to "+key+". "+description+
            "Use current engine capabilities, explain data requirements and suggest a candidate count. "
            "No backtesting, live activation, or modifications to existing strategies.")

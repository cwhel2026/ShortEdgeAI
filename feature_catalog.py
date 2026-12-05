"""Machine-readable contracts for completed-bar features; proxy labels are intentional."""
BINARY={'bull_ob_active','bear_ob_active','bull_ob_mitigation','bear_ob_mitigation','bull_fvg_retest','bear_fvg_retest','bull_fvg_active','bear_fvg_active','discount_zone','premium_zone','choch_bull','choch_bear','bull_flow_divergence','bear_flow_divergence','bos_bull','bos_bear','equal_highs','equal_lows','bull_sweep','bear_sweep','bull_engulfing','bear_engulfing','inside_bar'}
FRACTIONS={'body_range_ratio':(0,1),'upper_wick_ratio':(0,1),'lower_wick_ratio':(0,1),'cvd_imbalance':(-1,1),'obv_change':(-1,1),'fib_retracement':(0,1),'range_position':(None,None),'swing_trend':(-1,1)}
UNAVAILABLE={'funding_rate':'Historical funding snapshots and settlement schedules are not collected.','book_imbalance':'Historical level-two order book snapshots are not collected.','open_interest':'Open-interest history is not collected.','cross_market_return':'Synchronized cross-market observations are not yet implemented.'}
FLOW={'cvd_imbalance','bull_flow_divergence','bear_flow_divergence'}

def catalog():
    from factory import FEATURES
    result={}
    for name in sorted(FEATURES|set(UNAVAILABLE)):
        unit='percentage_points';bounds=(None,None)
        if name in BINARY:unit='binary';bounds=(0,1)
        elif name in FRACTIONS:unit='fraction' if name!='swing_trend' else 'direction';bounds=FRACTIONS[name]
        elif name in {'rsi','stochastic'}:unit='oscillator';bounds=(0,100)
        elif name=='volume_ratio':unit='multiple_of_prior_20_bar_mean';bounds=(0,None)
        elif name=='zscore':unit='standard_deviations'
        elif name in {'ema','sma','atr','macd','vwap'}:unit='quote_price'
        elif name=='obv':unit='base_volume'
        elif name=='funding_rate':unit='fraction_per_funding_interval'
        elif name=='book_imbalance':unit='fraction';bounds=(-1,1)
        elif name=='open_interest':unit='exchange_contract_units'
        result[name]={'unit':unit,'range':bounds,'availability':'unavailable' if name in UNAVAILABLE else 'recorded_aggressor_trades' if name in FLOW else 'completed_contiguous_ohlcv_bars',
            'reason':UNAVAILABLE.get(name),'warmup_bars':26 if name in {'macd','macd_pct'} else 21,
            'causal':True,'proxy':name in BINARY or name in {'swing_trend','bull_flow_divergence','bear_flow_divergence'},
            'definition_note':'Rolling, completed-bar calculation; state resets after missing bars. Price-action zones do not establish institutional activity.'}
    return result

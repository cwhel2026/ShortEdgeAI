"""Display observed data; never render fictitious fills or readiness."""
from orderflow_core import MARKETS

def telegram_summary(data,mode="radar"):
    lines=["📡 ORDER FLOW LAB","PAPER RESEARCH • DATA COMMISSIONING",""]
    if data["state"]=="not_started":return "\n".join(lines+["Collector has not written any data yet."])
    if data["state"]=="stale":lines.append("⚠️ Collector heartbeat is stale.")
    w=data.get("worker") or {}
    if mode=="health":
        lines.extend([f"Worker: {data['state']}",f"Fresh markets: {w.get('fresh_trades','unknown')}/8",
                      f"Fresh Bitunix books: {w.get('fresh_books','unknown')}/4",
                      f"Queue depth: {w.get('queue_depth','unknown')}",
                      "Order entry disabled during commissioning.",""])
    for s in data["markets"]:
        if s["venue"]!="BITUNIX":continue
        c=s.get("contract") or {};d=s.get("daily") or {};b=s.get("book") or {}
        lines.append(f"{s['symbol']} · {'fresh' if s['trade_fresh'] else 'STALE'}")
        if mode=="risk":
            lines.append(f"Requested {MARKETS[s['symbol']]}x · API max {c.get('max_leverage','unverified')}x · {'supported by reported tiers' if c.get('requested_supported') else 'blocked/unverified'}")
        else:
            lines.append(f"Last {d.get('close','unavailable')} · POC {d.get('poc','unavailable')}")
            lines.append(f"VAH {d.get('vah','unavailable')} · VAL {d.get('val','unavailable')}")
            spread=b.get("spread_bps")
            spread_text=f"{spread:.4f}" if isinstance(spread,(int,float)) else "unavailable"
            lines.append(f"Spread {spread_text} bps · {(s.get('clc') or {}).get('regime','unready')}")
            if d and d.get("vah")==d.get("val"):
                lines.append("Profile concentrated in one value-area bucket; level separation unready.")
        lines.append("")
    if mode=="setups":
        for c in data["candidates"][:5]:
            lines.extend([f"{c['symbol']} · {c['name']} · {c['side'].upper()}",
                f"Context: {c['context']['regime']} | Location: {c['location']['type']}",
                f"Confirmation candidate: {c['confirmation']['type']}",
                "Paper entry blocked; not a trade.",""])
        if not data["candidates"]:lines.append("No stored matching CLC candidates.")
    lines.append("Trade-side semantics and execution model await verification. No forward P&L has been recorded.")
    return "\n".join(lines)[:3900]

PAGE="""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Order Flow Lab | Short Edge AI</title><style>
:root{color-scheme:dark;--bg:#0a101a;--panel:#101b29;--line:#263449;--text:#edf4fb;--muted:#95a8bd;--accent:#5ee3c1}*{box-sizing:border-box}body{margin:0;font:14px/1.5 system-ui,sans-serif;background:var(--bg);color:var(--text)}main{max-width:1440px;padding:22px;margin:auto}a{color:var(--accent)}header{display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:12px}h1{font-size:27px;margin:0;letter-spacing:-.6px}h2{font-size:15px;margin:0 0 12px}small,.muted{color:var(--muted)}.status{padding:12px;background:#18263a;border-left:3px solid #e6ad5a;border-radius:6px;margin:15px 0}.panel{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:16px;min-width:0}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px;margin:14px 0}.metrics{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px;margin:14px 0}.metric{padding:12px;background:var(--panel);border:1px solid var(--line);border-radius:10px}.metric strong{display:block;font-size:20px;overflow-wrap:anywhere}.toolbar{display:flex;gap:8px;flex-wrap:wrap;margin:15px 0}button,input,select{background:#172536;color:var(--text);border:1px solid var(--line);border-radius:7px;padding:10px;font:inherit}button{cursor:pointer}button.active{border-color:var(--accent);color:var(--accent)}table{border-collapse:collapse;width:100%;font-size:12px;font-variant-numeric:tabular-nums}th,td{text-align:right;border-bottom:1px solid var(--line);padding:6px}th:first-child,td:first-child{text-align:left}canvas{width:100%;height:220px;display:block}.scroll{overflow:auto;max-height:350px}.row{border-bottom:1px solid var(--line);padding:9px 0}.positive{color:#6be6ba}.negative{color:#f08091}pre{white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px}@media(max-width:760px){main{padding:12px}.grid{grid-template-columns:1fr}.metrics{grid-template-columns:repeat(2,minmax(0,1fr))}h1{font-size:22px}}
</style></head><body><main><header><div><small>SHORT EDGE AI / INDEPENDENT RESEARCH DIVISION</small><h1>Order Flow Lab</h1></div><a href="/">Research terminal</a></header>
<div id="status" class="status">Connect your private research workspace. No real orders.</div>
<form id="auth"><input id="token" type="password" autocomplete="current-password" placeholder="Dashboard access token" aria-label="Access token" required><button>Unlock</button></form>
<section id="workspace" hidden><div class="toolbar" id="markets"></div><div class="metrics" id="metrics"></div>
<div class="grid"><div class="panel"><h2>Observed price checkpoints</h2><canvas id="price" aria-label="Observed Bitunix price history"></canvas><small>Sampled observations, not reconstructed OHLC.</small></div><div class="panel"><h2>Reported-side cumulative volume delta</h2><canvas id="cvd"></canvas><small>Bitunix filled-side semantics remain unverified.</small></div>
<div class="panel"><h2>Developing daily volume profile</h2><canvas id="profile"></canvas><div id="profileText"></div></div><div class="panel"><h2>Displayed order book / 15 levels</h2><div id="book" class="scroll"></div></div>
<div class="panel"><h2>Trade-based footprint</h2><select id="frame" aria-label="Footprint timeframe"><option value="15">15 sec</option><option value="30">30 sec</option><option value="60" selected>1 min</option><option value="180">3 min</option><option value="300">5 min</option><option value="900">15 min</option></select><div id="footprint" class="scroll"></div></div><div class="panel"><h2>CLC context / location / confirmation</h2><div id="setups"></div></div>
<div class="panel"><h2>Risk and contract validation</h2><div id="risk"></div></div><div class="panel"><h2>Independent Binance confirmation feed</h2><div id="secondary"></div></div>
<div class="panel"><h2>Data integrity / worker</h2><div id="health"></div></div><div class="panel"><h2>Paper accounts and performance</h2><p class="muted">Commissioning only. No simulated entries, equity curves or leaderboard returns until execution inputs are verified.</p></div></div></section>
<script>
const $=id=>document.getElementById(id),symbols=['BTCUSDT','ETHUSDT','SOLUSDT','XRPUSDT'];let symbol=symbols[0],token=sessionStorage.getItem('edgeToken')||'',snapshot=null,busy=false,epoch=0;
const fmt=x=>typeof x==='number'&&Number.isFinite(x)?x.toLocaleString('en-US',{maximumFractionDigits:6}):'Unavailable';
function el(tag,text,cls){const n=document.createElement(tag);n.textContent=text;if(cls)n.className=cls;return n}
function clear(id){const n=$(id);n.replaceChildren();return n}
function rows(id,values){const p=clear(id);for(const [a,b] of values){const r=el('div','','row');r.append(el('small',a),el('div',String(b??'Unavailable')));p.append(r)}}
function table(id,head,values){const p=clear(id);if(!values.length){p.append(el('p','No observations yet','muted'));return}const t=el('table',''),h=el('tr','');for(const a of head)h.append(el('th',a));t.append(h);for(const v of values){const r=el('tr','');for(const a of v)r.append(el('td',fmt(a)==='Unavailable'?String(a??'Unavailable'):fmt(a)));t.append(r)}p.append(t)}
function canvas(id){const c=$(id),w=c.clientWidth||350,h=220,d=devicePixelRatio||1;c.width=w*d;c.height=h*d;const ctx=c.getContext('2d');ctx.scale(d,d);return {ctx,w,h}}
function empty(ctx,msg){ctx.fillStyle='#95a8bd';ctx.font='13px system-ui';ctx.fillText(msg,12,26)}
function line(id,series){const {ctx,w,h}=canvas(id),valid=series.filter(s=>Number.isFinite(s.y));if(valid.length<2){empty(ctx,'Waiting for live observations');return}let lo=Math.min(...valid.map(x=>x.y)),hi=Math.max(...valid.map(x=>x.y));if(hi===lo){hi+=1;lo-=1}ctx.strokeStyle='#263449';for(let i=0;i<5;i++){ctx.beginPath();ctx.moveTo(0,20+i*45);ctx.lineTo(w,20+i*45);ctx.stroke()}ctx.fillStyle='#95a8bd';ctx.font='11px system-ui';ctx.fillText(fmt(hi),4,12);ctx.fillText(fmt(lo),4,h-4);ctx.strokeStyle='#5ee3c1';ctx.lineWidth=1.8;ctx.beginPath();let previous=null;series.forEach((s,i)=>{if(!Number.isFinite(s.y)){previous=null;return}const x=8+i*(w-16)/Math.max(1,series.length-1),y=20+(hi-s.y)/(hi-lo)*(h-40);if(previous===null||previous!==s.segment)ctx.moveTo(x,y);else ctx.lineTo(x,y);previous=s.segment});ctx.stroke()}
function profile(p){const {ctx,w,h}=canvas('profile');if(!p||!p.levels?.length){empty(ctx,'No observed profile');return}const levels=p.levels,max=Math.max(...levels.map(r=>r[1]+r[2])),step=Math.max(1,(h-20)/levels.length);for(let i=0;i<levels.length;i++){const [price,b,s]=levels[i],y=h-10-(i+1)*step;ctx.fillStyle='#426f86';ctx.fillRect(0,y,b/max*(w-68),Math.max(1,step-1));ctx.fillStyle='#b46078';ctx.fillRect(b/max*(w-68),y,s/max*(w-68),Math.max(1,step-1));if(price===p.poc||price===p.val||price===p.vah){ctx.fillStyle='#edf4fb';ctx.font='10px system-ui';ctx.fillText(fmt(price),w-65,y+10)}}}
function renderFoot(){const f=snapshot?.footprints?.find(x=>x.frame===Number($('frame').value));table('footprint',['Price','Reported buy','Reported sell','Delta'],(f?.levels||[]).slice().reverse().map(([p,b,s])=>[p,b,s,b-s]))}
async function api(path){const r=await fetch(path,{headers:{Authorization:'Bearer '+token},cache:'no-store'});if(!r.ok)throw Error(r.status===401?'Access token rejected':'Data unavailable');return r.json()}
async function refresh(){if(!token||busy)return;busy=true;const e=++epoch,s=symbol;try{const data=await api('/research/orderflow/status?symbol='+s);if(e!==epoch||s!==symbol)return;$('auth').hidden=true;$('workspace').hidden=false;sessionStorage.setItem('edgeToken',token);const b=data.markets.find(x=>x.venue==='BITUNIX'),n=data.markets.find(x=>x.venue==='BINANCE');snapshot=b;$('status').textContent='Paper-only commissioning | '+data.state+' | execution blocked pending verified feed and risk inputs';const d=b?.daily||{},book=b?.book||{},c=b?.contract||{},m=b?.mark||{};const metrics=clear('metrics');for(const [label,value] of [['Observed last price',fmt(d.close)],['Trade feed',b?.trade_fresh?'Fresh':'Stale / unavailable'],['Reported delta',fmt(b?.cvd_reported_side)],['Requested leverage',(c.requested_leverage||({BTCUSDT:200,ETHUSDT:200,SOLUSDT:100,XRPUSDT:100})[s])+'x']]){const x=el('div','','metric');x.append(el('small',label),el('strong',value));metrics.append(x)}
profile(d);rows('profileText',[['POC',fmt(d.poc)],['Value area',fmt(d.val)+' – '+fmt(d.vah)],['VWAP',fmt(d.vwap)],['Coverage','Observed segment only; levels may be truncated']]);table('book',['Bid price','Bid qty','Ask price','Ask qty'],Array.from({length:Math.max(book.bids?.length||0,book.asks?.length||0)},(_,i)=>[...(book.bids?.[i]||[null,null]),...(book.asks?.[i]||[null,null])]));renderFoot();
rows('risk',[['Requested / published max',fmt(c.requested_leverage)+'x / '+fmt(c.max_leverage)+'x'],['Tier check',c.requested_supported?'Supported by published tiers':'Unverified or unsupported'],['REST mark / index',fmt(m.markPrice)+' / '+fmt(m.indexPrice)],['Next funding time',m.nextFundingTime?new Date(m.nextFundingTime).toISOString():'Unavailable'],['Risk tiers','0.25% / 0.5% / 1%'],['Orders','Disabled; estimates only']]);rows('secondary',[['Trade freshness',n?.trade_fresh?'Fresh':'Unavailable/stale'],['Reported delta',fmt(n?.cvd_reported_side)],['Received aggregate trades',fmt(n?.received_trades)],['Execution source','Never used as a Bitunix fill']]);rows('health',[['Observed markets',data.worker?.markets],['Fresh trades',data.worker?.fresh_trades],['Queue depth',data.worker?.queue_depth],['Bitunix segment',b?.segment],['Gap resets',b?.gaps],['Last reset',b?.last_reset],['Trade latency (seconds)',fmt(b?.latency_s)],['Snapshot age (seconds)',fmt(b?.snapshot_age)]]);
const setups=clear('setups');setups.append(el('p','Regime: '+(b?.clc?.regime||'unready')+' | '+(b?.sessions||[]).join(', ')));for(const x of data.candidates.slice(0,8)){const z=el('div','','row');z.append(el('strong',x.name+' · '+x.side.toUpperCase()),el('div',x.context.regime+' / '+x.location.type+' / '+x.confirmation.type),el('small','Candidate only • '+(x.risk_screen||[]).map(y=>y.reason).join(', ')));setups.append(z)}if(!data.candidates.length)setups.append(el('small','No stored matching candidates.'));
const hist=await api('/research/orderflow/history?symbol='+s+'&venue=BITUNIX');if(e!==epoch||s!==symbol)return;line('price',hist.rows.map(x=>({y:x.trade_fresh?x.price:null,segment:x.segment})));line('cvd',hist.rows.map(x=>({y:x.trade_fresh?x.cvd_reported_side:null,segment:x.segment})));
}catch(err){$('status').textContent=err.message+' | No current data verified';$('workspace').hidden=true;$('auth').hidden=false}finally{busy=false}}
for(const s of symbols){const b=el('button',s);b.onclick=()=>{symbol=s;epoch++;snapshot=null;document.querySelectorAll('#markets button').forEach(x=>x.classList.toggle('active',x.textContent===s));refresh()};b.classList.toggle('active',s===symbol);$('markets').append(b)}
$('auth').onsubmit=e=>{e.preventDefault();token=$('token').value;refresh()};$('frame').onchange=renderFoot;refresh();setInterval(refresh,5000);
</script></main></body></html>"""

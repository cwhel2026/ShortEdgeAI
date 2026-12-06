"""Authenticated research infrastructure dashboard (HTML)."""

INFRASTRUCTURE_PAGE = r"""<!doctype html>
<html lang="en"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Short Edge AI | Research infrastructure</title>
<style>
:root{color-scheme:dark;--bg:#0a0c10;--panel:#13161c;--line:#2a2f38;--muted:#8b93a1;--ok:#5bd6a0;--warn:#fbbf24;--bad:#f87171}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:#eef1f6;font:14px/1.5 system-ui,sans-serif}
.wrap{max-width:1200px;margin:auto;padding:20px 16px 48px}
header{display:flex;flex-wrap:wrap;justify-content:space-between;gap:12px;border-bottom:1px solid var(--line);padding-bottom:16px;margin-bottom:20px}
h1{font-size:24px;margin:0} h2{font-size:15px;margin:0 0 12px}
.pill{font-size:10px;letter-spacing:.08em;border:1px solid #365448;color:var(--ok);padding:6px 10px;border-radius:4px}
.toolbar{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:16px}
button,input{font:inherit;border-radius:6px;border:1px solid var(--line);background:#1a1f28;color:inherit;padding:8px 12px}
button.primary{background:var(--ok);color:#062216;border:0;font-weight:650}button{cursor:pointer}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:1px;background:var(--line);border:1px solid var(--line);margin:12px 0}
.metric{background:var(--panel);padding:12px}.metric small{display:block;color:var(--muted);font-size:11px}
.metric strong{font-size:19px;font-variant-numeric:tabular-nums}
.panel{background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:16px;margin-bottom:16px}
table{width:100%;border-collapse:collapse;font-size:12px;font-variant-numeric:tabular-nums}
th,td{padding:8px 6px;border-bottom:1px solid var(--line);text-align:right}
th{color:var(--muted);font-size:10px;text-transform:uppercase}td:first-child,th:first-child{text-align:left}
.warn{color:var(--warn)}.bad{color:var(--bad)}.ok{color:var(--ok)}.muted{color:var(--muted)}
#login{max-width:420px;margin:10vh auto;padding:20px;border:1px solid var(--line);border-radius:8px;background:var(--panel)}
#errors{margin:0;padding:0;list-style:none}#errors li{padding:8px 0;border-bottom:1px solid var(--line);color:var(--warn)}
a{color:var(--ok)}
</style></head><body>
<div id="login" class="panel"><h1>Infrastructure console</h1>
<p class="muted">Forward paper research · live execution disabled</p>
<input id="token" type="password" placeholder="Dashboard access token" style="width:100%;margin:8px 0">
<button class="primary" id="unlock" style="width:100%">Unlock</button>
<p id="loginErr" class="bad"></p></div>
<div id="app" hidden class="wrap">
<header><div><h1>Research infrastructure</h1>
<p class="muted">Capacity · workers · evolution · integrity</p>
<p><a href="/">← Research terminal</a></p></div><span class="pill">FORWARD PAPER ONLY</span></header>
<div class="toolbar"><button class="primary" id="refresh">Refresh</button><button id="lock">Lock</button>
<span class="muted" id="updated">—</span></div>
<ul id="errors"></ul><div class="grid" id="kpis"></div>
<div class="panel"><h2>Forward test capacity</h2><div class="grid" id="capacity"></div>
<p class="muted" id="headroom"></p><h2 style="font-size:13px;color:var(--muted)">Recent state changes</h2><div id="capacityRecent"></div></div>
<div class="panel"><h2>Execution queue &amp; evaluation</h2><div class="grid" id="queue"></div></div>
<div class="panel"><h2>Workers, partitions &amp; leases</h2><div id="workers"></div></div>
<div class="panel"><h2>Evolution intelligence (closed forward trades only)</h2><div id="evolution"></div></div>
<div class="panel"><h2>Ancestry &amp; mutations</h2><div id="ancestry"></div></div>
<div class="panel"><h2>Limit enforcement model</h2><pre id="limits" class="muted"></pre></div>
</div>
<script>
const $=id=>document.getElementById(id);
let token=sessionStorage.getItem('infraToken')||'';
function stat(parent,label,value,cls){const d=document.createElement('div');d.className='metric';
d.innerHTML='<small>'+label+'</small><strong'+(cls?' class="'+cls+'"':'')+'>'+value+'</strong>';parent.appendChild(d)}
async function api(path){const r=await fetch(path,{headers:{Authorization:'Bearer '+token},cache:'no-store'});
if(!r.ok)throw new Error(r.status===401?'Invalid token':'HTTP '+r.status);return r.json()}
function table(parent,headers,rows){if(!rows.length){parent.innerHTML='<p class="muted">No data.</p>';return}
const t=document.createElement('table'),hr=document.createElement('tr');
headers.forEach(h=>{const th=document.createElement('th');th.textContent=h;hr.appendChild(th)});
const thead=document.createElement('thead');thead.appendChild(hr);t.appendChild(thead);
const tb=document.createElement('tbody');rows.forEach(row=>{const tr=document.createElement('tr');
row.forEach(c=>{const td=document.createElement('td');td.textContent=c??'—';tr.appendChild(td)});tb.appendChild(tr)});
t.appendChild(tb);parent.replaceChildren(t)}
function integrityWarnings(cap,infra,ops,q){const w=[];const c=cap.research_capacity?.counts||{};
const lim=c.limit||10000,active=c.active_forward||0;
const awaiting=(c.awaiting_capacity||0)+(c.awaiting_indicators||0);
if(awaiting)w.push(awaiting+' strategies in awaiting_capacity / awaiting_indicators (explicit, not silent).');
if(active>=lim*.9)w.push('Capacity headroom low: '+active+' / '+lim+' active forward tests.');
const age=q.oldest_event_age_s??infra.execution_metrics?.oldest_event_age_s;
if(age!=null&&age>3)w.push('Queue oldest event age '+age+'s (>3s target).');
const depth=q.queue_depth??infra.execution_metrics?.queue_depth;
if(depth!=null&&depth>50000)w.push('Queue depth '+depth.toLocaleString()+'.');
(ops.retired_count||0)>0&&w.push(ops.retired_count+' retired strategies (entries blocked).');
(integrityWarnings._leases=infra.partition_leases||[]).forEach(l=>{
if(l.expires_at<Date.now()/1000)w.push('Expired lease: '+l.holder);});
return w}
async function load(){if(!token)return;$('updated').textContent='Refreshing…';$('errors').replaceChildren();
try{const [cap,infra]=await Promise.all([api('/system/research-capacity'),api('/system/research-infrastructure')]);
const ops=infra.ops||{};const counts=cap.research_capacity?.counts||{};
const q=cap.execution_queue||{};const em=infra.execution_metrics||{};
const kpis=$('kpis');kpis.replaceChildren();
stat(kpis,'Active forward',counts.active_forward??'—','ok');
stat(kpis,'Registered',ops.registered_strategies??'—');
stat(kpis,'Dynamic catalog',ops.dynamic_active??'—');
stat(kpis,'Awaiting capacity',counts.awaiting_capacity??0,counts.awaiting_capacity?'warn':'');
stat(kpis,'Awaiting indicators',counts.awaiting_indicators??0,counts.awaiting_indicators?'warn':'');
stat(kpis,'Retired',ops.retired_count??0);
stat(kpis,'Open positions',ops.open_positions??'—');
stat(kpis,'Queue depth',q.queue_depth??em.queue_depth??'—');
stat(kpis,'Eval rate /s',q.throughput_eps??em.throughput_eps??'—');
stat(kpis,'Lag (s)',q.oldest_event_age_s??em.oldest_event_age_s??'—',
(q.oldest_event_age_s??em.oldest_event_age_s)>3?'warn':'');
const lim=counts.limit||10000,active=counts.active_forward||0;
$('headroom').textContent='Headroom: '+(lim-active)+' / '+lim+' active forward-test slots';
const capG=$('capacity');capG.replaceChildren();
stat(capG,'Active',active);stat(capG,'Awaiting capacity',counts.awaiting_capacity??0);
stat(capG,'Awaiting indicators',counts.awaiting_indicators??0);stat(capG,'Limit',lim);
table($('capacityRecent'),['Strategy','State','Reason','Updated'],
(cap.research_capacity?.recent||[]).map(r=>[String(r.strategy_id).slice(0,12),r.state,r.reason||'',
r.updated_ts?new Date(r.updated_ts*1000).toLocaleString():'']));
const qg=$('queue');qg.replaceChildren();
stat(qg,'Depth',q.queue_depth??'—');stat(qg,'Throughput',q.throughput_eps??'—');
stat(qg,'Oldest age (s)',q.oldest_event_age_s??'—');stat(qg,'Scanners',q.active_scanners??'—');
const workers=infra.workers||[],leases=infra.partition_leases||[];
table($('workers'),['Type','Id','Detail','Seen','Expires'],workers.map(w=>['Worker','shard '+w.worker_id+'/'+w.worker_count,
w.role,new Date(w.ts*1000).toLocaleString(),'—']).concat(leases.map(l=>['Lease',l.holder,'fence '+l.fence_token,
new Date(l.heartbeat_at*1000).toLocaleString(),new Date(l.expires_at*1000).toLocaleString()])));
const evo=ops.evolution_head||[];
table($('evolution'),['Strategy','Closed','Confidence','Expectancy','PF','MFE%','MAE%','Weaknesses'],evo.map(e=>[
String(e.strategy_id).slice(0,12),e.closed,e.confidence,
e.metrics?.expectancy_usd?.toFixed(2),e.metrics?.profit_factor?.toFixed(2)||'—',
e.metrics?.avg_mfe_pct?.toFixed(2)||'—',e.metrics?.avg_mae_pct?.toFixed(2)||'—',
(e.weaknesses||[]).join('; ')||'—']));
const tree=$('ancestry');tree.replaceChildren();
const anc=ops.ancestry_recent||[];
if(!anc.length){tree.innerHTML='<p class="muted">No mutations yet.</p>';}
else{const ul=document.createElement('ul');ul.style.listStyle='none';ul.style.padding='0';
anc.forEach(a=>{const li=document.createElement('li');li.style.padding='6px 0';li.style.borderBottom='1px solid var(--line)';
li.innerHTML='<span class="muted">parent</span> '+String(a.parent_id||'—').slice(0,12)+
' → <strong>'+String(a.strategy_id).slice(0,12)+'</strong><br><small>'+(a.mutation_rationale||'—')+'</small>';
ul.appendChild(li)});tree.appendChild(ul);}
$('limits').textContent=JSON.stringify(ops.limit_model||infra.ops?.limit_model||{},null,2);
integrityWarnings(cap,infra,ops,q).forEach(m=>{const li=document.createElement('li');li.textContent=m;$('errors').appendChild(li)});
$('updated').textContent='Updated '+new Date().toLocaleTimeString();
}catch(e){$('updated').textContent=e.message}}
$('unlock').onclick=async()=>{token=$('token').value;try{await api('/system/research-capacity');
sessionStorage.setItem('infraToken',token);$('login').hidden=true;$('app').hidden=false;await load()}
catch(e){$('loginErr').textContent=e.message}};
$('refresh').onclick=load;$('lock').onclick=()=>{token='';sessionStorage.removeItem('infraToken');
$('app').hidden=true;$('login').hidden=false};
if(token){$('token').value=token;$('unlock').click()}
setInterval(()=>{if(!$('app').hidden&&!document.hidden)load()},30000);
</script></body></html>"""
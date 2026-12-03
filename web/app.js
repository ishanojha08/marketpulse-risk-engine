'use strict';
const $=id=>document.getElementById(id);
const fmt=n=>Number(n||0).toLocaleString('en-US',{maximumFractionDigits:1});
const money=n=>'$'+fmt(Number(n||0)/10000);
async function fetchJson(url){const r=await fetch(url,{cache:'no-store'});if(!r.ok)throw new Error('HTTP '+r.status);return r.json();}
function blank(message){$('chart-empty').textContent=message;$('chart-empty').hidden=false;}
function lineChart(rows){
 const canvas=$('chart'),rect=canvas.getBoundingClientRect(),dpr=window.devicePixelRatio||1;
 canvas.width=rect.width*dpr;canvas.height=rect.height*dpr;
 const ctx=canvas.getContext('2d');ctx.scale(dpr,dpr);ctx.clearRect(0,0,rect.width,rect.height);
 const points=rows.slice().reverse().map(x=>Number(x.vwap)).filter(Number.isFinite);
 if(points.length<2){blank('Publish enough events to close at least two 1-minute windows.');return;}
 $('chart-empty').hidden=true;const pad={left:50,right:14,top:24,bottom:24},w=rect.width-pad.left-pad.right,h=rect.height-pad.top-pad.bottom;
 let mn=Math.min(...points),mx=Math.max(...points);if(mn===mx){mn-=1;mx+=1;}const range=mx-mn;
 ctx.font='11px system-ui';ctx.strokeStyle='#26374b';ctx.fillStyle='#8ca7c0';ctx.lineWidth=1;
 for(let i=0;i<=4;i++){const y=pad.top+i*h/4;ctx.beginPath();ctx.moveTo(pad.left,y);ctx.lineTo(pad.left+w,y);ctx.stroke();ctx.fillText((mx-range*i/4).toFixed(2),0,y+4);}
 const xy=(p,i)=>[pad.left+w*i/(points.length-1),pad.top+h*(mx-p)/range];
 const grad=ctx.createLinearGradient(0,pad.top,0,pad.top+h);grad.addColorStop(0,'rgba(53,214,196,0.18)');grad.addColorStop(1,'rgba(53,214,196,0.01)');
 ctx.beginPath();points.forEach((p,i)=>{const [x,y]=xy(p,i);i?ctx.lineTo(x,y):ctx.moveTo(x,y);});
 ctx.lineTo(pad.left+w,pad.top+h);ctx.lineTo(pad.left,pad.top+h);ctx.fillStyle=grad;ctx.fill();
 ctx.beginPath();points.forEach((p,i)=>{const[x,y]=xy(p,i);i?ctx.lineTo(x,y):ctx.moveTo(x,y);});ctx.strokeStyle='#35d6c4';ctx.lineWidth=2.5;ctx.stroke();
 $('chart-range').textContent=`${points.length} completed windows · Latest VWAP $${points[points.length-1].toFixed(4)}`;
}
function renderFlow(items){const target=$('risk-items');target.replaceChildren();const data=items.slice(0,6);
 if(!data.length){target.textContent='No completed flow windows yet.';return;}
 for(const item of data){const limit=250000*10000;const v=Number(item.gross_notional_units),breach=!!Number(item.limit_breached);
 const box=document.createElement('div');box.className='risk-item'+(breach?' breach':'');
 const top=document.createElement('div');top.className='risk-item-top';
 const left=document.createElement('span');left.className='risk-symbol';left.textContent=item.symbol;
 const right=document.createElement('span');right.className='risk-number';right.textContent=money(v);top.append(left,right);
 const track=document.createElement('div');track.className='risk-track';const fill=document.createElement('div');fill.className='risk-fill';fill.style.width=Math.min(100,100*v/limit)+'%';track.append(fill);
 const bottom=document.createElement('div');bottom.className='risk-item-bottom';
 const type=document.createElement('span');type.textContent=breach?'GROSS NOTIONAL LIMIT BREACH':'WITHIN DEMO LIMIT';
 const count=document.createElement('strong');count.textContent=fmt(item.fill_count)+' fills';bottom.append(type,count);
 box.append(top,track,bottom);target.append(box);
 }}
function renderPositions(positions, exposure){
 const root=$('positions');root.replaceChildren();
 if(!positions.length){root.textContent='No positions to show.';return;}
 for(const p of positions){
 const chip=document.createElement('div');chip.className='position';
 const sym=document.createElement('div');sym.className='sym';sym.textContent=p.symbol;
 const qty=document.createElement('div');qty.className='qty'+(Number(p.net_quantity)<0?' short':'');
 qty.textContent=fmt(p.net_quantity)+' shares';chip.append(sym,qty);root.append(chip);
 }
 const e=exposure?.[0];$('exposure').textContent=e?
  'Indicative gross value (last completed VWAP): $'+fmt(e.indicative_gross_value)+
  ' · not live risk exposure' : 'Indicative gross value unavailable';
}
function renderQuarantine(items){const body=$('quarantine');body.replaceChildren();
 if(!items.length){const tr=document.createElement('tr');const td=document.createElement('td');td.colSpan=4;td.className='muted';td.textContent='No quarantined events';tr.append(td);body.append(tr);return;}
 for(const item of items){const tr=document.createElement('tr');for(const key of ['source','event_id','reason','received_at']){const td=document.createElement('td');td.textContent=String(item[key]??'');tr.append(td);}body.append(tr);}}
async function refresh(){const button=$('refresh');button.disabled=true;button.textContent='↻ Loading...';
 try{const [overview,bars,flows,quarantine,positions,exposure]=await Promise.all([
 fetchJson('/api/overview'),fetchJson('/api/bars?symbol='+encodeURIComponent($('symbol').value)),
 fetchJson('/api/flows?portfolio='+encodeURIComponent($('portfolio').value)),fetchJson('/api/quarantine?limit=12'),
 fetchJson('/api/positions?portfolio='+encodeURIComponent($('portfolio').value)),
 fetchJson('/api/exposure?portfolio='+encodeURIComponent($('portfolio').value))]);
 const b=overview.bars[0]||{},f=overview.flows[0]||{},a=overview.alerts[0]||{};
 $('kpi-trades').textContent=fmt(b.trades);$('kpi-fills').textContent=fmt(f.fills);
 $('kpi-windows').textContent=fmt(b.windows);$('kpi-alerts').textContent=fmt(a.total);
 lineChart(bars);renderFlow(flows);renderPositions(positions,exposure);renderQuarantine(quarantine);
 $('health').textContent='● ClickHouse connected';$('health').className='health ok';
 $('updated').textContent='Updated '+new Date().toLocaleTimeString();
 }catch(err){$('health').textContent='● Pipeline unavailable';$('health').className='health';blank('No connection to ClickHouse. Start the Compose stack and process events.');console.error(err);
 }finally{button.disabled=false;button.textContent='↻ Refresh data';}}
$('refresh').addEventListener('click',refresh);$('symbol').addEventListener('change',refresh);$('portfolio').addEventListener('change',refresh);
window.addEventListener('resize',()=>{if(window.__marketBars)lineChart(window.__marketBars)});
// Refresh on demand rather than issuing background requests from a hidden tab.
refresh();

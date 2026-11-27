const $ = (q, r=document) => r.querySelector(q);
const $$ = (q, r=document) => [...r.querySelectorAll(q)];
const app = {
  bot:null, scout:null, board:null, selectedTicker:"", settingsLoaded:false, allocationMode:"usd", timer:null, live:null, liveBusy:false, pollBusy:false, chartWindow:300, pnlWindow:3600
};
const ASSETS=["BTC","ETH","SOL","XRP","DOGE","BNB","HYPE","NEAR","ZEC"];
const ASSET_COLORS={BTC:"#ff6a2a",ETH:"#5be8ff",SOL:"#9a7cff",XRP:"#d9e1e8",DOGE:"#f1c65b",BNB:"#f3ba2f",HYPE:"#5df2bf",NEAR:"#b8f7dd",ZEC:"#f4b728"};
const assetToggleId=a=>`#enable${a[0]}${a.slice(1).toLowerCase()}`;

const money = v => Number.isFinite(+v) ? `$${(+v).toFixed(2)}` : "—";
const signedMoney = v => Number.isFinite(+v) ? `${+v<0?"-":""}$${Math.abs(+v).toFixed(2)}` : "—";
const pct = v => Number.isFinite(+v) ? `${(+v*100).toFixed(1)}%` : "—";
const cents = v => v != null && Number.isFinite(+v) ? `${(+v*100).toFixed(Number.isInteger(+v*100)?0:2)}¢` : "—";
const num = (v,d=2) => Number.isFinite(+v) ? (+v).toFixed(d) : "—";
const price = v => {if(!Number.isFinite(+v))return "—";const n=+v,d=Math.abs(n)<1?6:Math.abs(n)<100?4:2;return `$${n.toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:d})}`};
const esc = s => String(s??"").replace(/[&<>'"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;","'":"&#39;",'"':"&quot;"}[c]));

async function api(path, options={}){
  const controller=new AbortController();
  const timer=(options.method||"GET").toUpperCase()==="GET"?setTimeout(()=>controller.abort(),15000):null;
  try{
    const res = await fetch(path,{cache:"no-store",...options,signal:options.signal||controller.signal,headers:{"Content-Type":"application/json",...(options.headers||{})}});
    let data={}; try{data=await res.json()}catch(e){if(controller.signal.aborted)throw e}
    if(!res.ok || data.ok===false) throw new Error(data.error || `${res.status} ${res.statusText}`);
    return data;
  }finally{clearTimeout(timer)}
}
function renderUniversal(s){
  const state=$("#universalState"), stats=$("#universalStats"), watch=$("#universalWatch"), blocks=$("#universalBlocks");
  if(!s || s.error){state.textContent=s?.error||"SCOUT UNAVAILABLE";return}
  const u=s.universe||{}, seen=Object.values(u.markets_seen||{}).reduce((a,b)=>a+(+b||0),0), labels=s.ledger?.verified_counts||{}, age=Date.now()/1000-(s.updated_ts||0);
  const jevState=!s.jev_enabled?"JEV OFF":!app.bot?"JEV STATUS PENDING":app.bot.runtime?.profit_mode==="price_only"?"JEV HELD BY PRICE ONLY":"JEV MODE ALLOWS CALLS";
  state.textContent=`${age<15?"LIVE":"STALE"} · SHADOW ONLY · ${jevState} · ${u.coverage||"scan starting"} · ${Math.round(age)}s AGO`;
  stats.innerHTML=`<div><small>LISTING ROWS CHECKED</small><strong>${seen.toLocaleString()}</strong></div><div><small>WATCH CANDIDATES</small><strong>${u.candidates||0}</strong></div><div><small>LIVE BOOKS</small><strong>${age<15?(s.stream?.books_ready||0):"—"}</strong></div><div><small>DEPTH-VERIFIED PATHS</small><strong>${(labels.target||0)+(labels.stop||0)+(labels.timeout||0)}</strong></div><div><small>MODEL CALLS / HOUR</small><strong>${s.jev_calls_hour||0}</strong></div><div><small>SHADOW JEV BUY NET</small><strong>${signedMoney(s.ledger?.selected_buy_net_usd||0)}</strong></div><div><small>SHADOW BASELINE NET</small><strong>${signedMoney(s.ledger?.baseline_net_usd||0)}</strong></div>`;
  const rows=(u.watchlist||[]).slice(0,8);
  watch.innerHTML=rows.length?rows.map(r=>`<div><b>${esc(r.ticker)}</b><span>${esc(r.title||"")}</span><small>24H VOLUME ${esc(r.volume_24h??"—")} · BOOK CHECK PENDING</small></div>`).join(""):'<div>Nothing meets the first liquidity and spread checks yet.</div>';
  const common=Object.entries(u.rejected||{}).sort((a,b)=>b[1]-a[1]).slice(0,4).map(([reason,n])=>({reason,n}));
  const specific=(s.diagnostics||[]).filter(d=>d.blockers?.length).slice(-4).reverse().map(d=>({reason:d.blockers[0],ticker:d.ticker}));
  blocks.innerHTML=[...common,...specific].map(r=>`<div><b>${esc(r.reason)}</b><small>${r.ticker?esc(r.ticker):`${(+r.n).toLocaleString()} MARKET RECORDS`}</small></div>`).join("")||'<div>No checks reported yet.</div>';
}
async function pollUniversal(){try{const d=await api('/api/universal');app.scout=d.scout;renderUniversal(d.scout)}catch(e){$("#universalState").textContent="SCOUT STATUS UNAVAILABLE"}}
function renderLaya(s){
  const state=$("#layaState"), stats=$("#layaStats"), orders=$("#layaOrders"), blocks=$("#layaBlocks");
  if(!s){state.textContent="LAYA STATUS UNAVAILABLE";return}
  const age=Date.now()/1000-(s.updated_ts||0);
  const fresh=Number.isFinite(age)&&age<20;
  state.textContent=`${fresh?"LIVE":"STALE"} · ${s.armed?"ARMED":"PAPER"} · ${s.sweep_done?"SWEEP WRAPPED":"SWEEP CONTINUING"} · ${Number.isFinite(age)?Math.round(age)+"s AGO":"NO REPORT"}`;
  if(s.stopped){state.textContent="STOPPED · NO NEW LAYA ORDERS"}
  else if(s.error){state.textContent=`ERROR · ${s.error}`}
  stats.innerHTML=`<div><small>MARKETS THIS PASS</small><strong>${s.markets??"—"}</strong></div><div><small>LAYA DECISIONS</small><strong>${s.laya_requests??0}</strong></div><div><small>ORDERS THIS PASS</small><strong>${(s.orders||[]).length}</strong></div><div><small>OPEN POSITIONS</small><strong>${(s.open_positions||[]).length}</strong></div><div><small>UNCHANGED BOOKS SKIPPED</small><strong>${s.skipped_unchanged_book??0}</strong></div>`;
  const open=(s.open_positions||[]).map(p=>`<div><b>${esc(p.ticker)} ${esc(String(p.side||"").toUpperCase())}</b><span>${p.dry_run?"PAPER":"LIVE"} · ${esc(p.qty)} @ ${cents(p.entry_ask)}</span><small>FEE EXIT ${cents(p.exit_bid)} · CONF ${num(p.confidence,2)}</small></div>`);
  const placed=(s.orders||[]).map(p=>`<div><b>BUY ${esc(String(p.side||"").toUpperCase())} ${esc(p.ticker)}</b><span>${esc(p.qty)} @ ${cents(p.entry_ask)}</span><small>${p.dry_run?"LOGGED ONLY":"SENT"}</small></div>`);
  orders.innerHTML=[...placed,...open].join("")||'<div>No order on this pass.</div>';
  const skipped=Object.entries(s.rejected||{}).sort((a,b)=>b[1]-a[1]).slice(0,8);
  blocks.innerHTML=skipped.map(([reason,n])=>`<div><b>${esc(reason)}</b><small>${(+n).toLocaleString()} MARKET RECORDS</small></div>`).join("")||'<div>No skip reasons on this pass.</div>';
}
async function pollLaya(){try{const d=await api('/api/laya');renderLaya(d.laya)}catch(e){$("#layaState").textContent="LAYA STATUS UNAVAILABLE"}}
function toast(message,error=false){const t=$("#toast");t.textContent=message;t.className=`toast show${error?" error":""}`;clearTimeout(t._to);t._to=setTimeout(()=>t.className="toast",4200)}
function secondsLabel(v){if(!Number.isFinite(+v)) return "—"; v=+v; if(v<60)return `${Math.max(0,Math.round(v))}s`;return `${Math.floor(v/60)}m ${Math.round(v%60)}s`}

function initField(){
  const c=$("#field"),x=c.getContext("2d");let pts=[];
  function resize(){c.width=innerWidth*devicePixelRatio;c.height=innerHeight*devicePixelRatio;x.setTransform(devicePixelRatio,0,0,devicePixelRatio,0,0);pts=Array.from({length:Math.min(70,Math.floor(innerWidth/18))},()=>({x:Math.random()*innerWidth,y:Math.random()*innerHeight,v:(Math.random()-.5)*.18,r:Math.random()*1.3+.2}))}
  function draw(t){x.clearRect(0,0,innerWidth,innerHeight);x.lineWidth=.5;for(let i=0;i<pts.length;i++){let p=pts[i];p.y+=p.v;p.x+=Math.sin(t/2600+i)*.04;if(p.y<0)p.y=innerHeight;if(p.y>innerHeight)p.y=0;x.fillStyle=i%7===0?"rgba(200,255,61,.34)":"rgba(155,177,174,.16)";x.beginPath();x.arc(p.x,p.y,p.r,0,Math.PI*2);x.fill();if(i>0&&i%3===0){let q=pts[i-1];let d=Math.hypot(p.x-q.x,p.y-q.y);if(d<180){x.strokeStyle=`rgba(120,150,145,${.08*(1-d/180)})`;x.beginPath();x.moveTo(p.x,p.y);x.lineTo(q.x,q.y);x.stroke()}}}requestAnimationFrame(draw)}
  addEventListener("resize",resize);resize();requestAnimationFrame(draw)
}

function contractLabel(row){const t=row.contract_terms;if(!t)return price(row.threshold,row.asset);if(t.strike_type==="between")return `${price(t.threshold,row.asset)} – ${price(t.cap_strike,row.asset)}`;return `${t.strike_type.startsWith("less")?"Below":"Above"} ${price(t.threshold,row.asset)}`}
function marketIdentity(row){
  const section=row.market_type==="15m"?"15-minute":row.contract_terms?.strike_type==="between"?"Hourly range":row.market_type?"Hourly threshold":"Contract";
  const expiry=row.close_time?new Date(row.close_time).toLocaleString("en-US",{timeZone:"America/New_York",month:"short",day:"numeric",hour:"numeric",minute:"2-digit",timeZoneName:"short"}):"";
  const strike=row.subtitle||(row.threshold!=null?contractLabel(row):row.ticker);
  return `${section} · ${row.title||row.asset||""} · ${strike}${expiry?" · "+expiry:""}`;
}
function decisionStrategy(d){const mode=app.bot?.runtime?.profit_mode;if(mode==="price_only")return "price_only";if(["fast_swing","jev_direct"].includes(mode))return "swing";return (d?.swing_ev??-99)>(d?.adjusted_edge??-99)?"swing":"settlement"}
function decisionScore(d){const strategy=decisionStrategy(d);return strategy==="price_only"?d?.price_only_score:strategy==="swing"?d?.swing_ev:d?.adjusted_edge}
function activeBlockers(d){const strategy=decisionStrategy(d),key=strategy==="price_only"?"price_only_blockers":strategy==="swing"?"swing_blockers":"settlement_blockers";return d?.[key]||d?.blockers||[]}
function renderMarketBoard(){
  const rows=app.board?.markets||[];const grid=$("#marketGrid");
  if(!rows.length){grid.innerHTML='<div class="empty-state">NO ELIGIBLE SUPPORTED CRYPTO MARKET RETURNED YET.</div>';return}
  const top=[];for(const asset of ASSETS){const a=rows.filter(r=>r.asset===asset);top.push(...a.filter(r=>(app.bot?.tracked_markets||[]).some(t=>t.ticker===r.ticker)));for(const r of a.slice(0,2)){if(!top.some(t=>t.ticker===r.ticker))top.push(r)}}
  grid.innerHTML=top.map(original=>{
    const live=app.bot?.live_books?.[original.ticker];
    const r=live?.market_stream_connected&&live?.book_consistent?{...original,...live}:original;
    const analysis=app.bot?.analyses?.[r.ticker];
    const decision=(app.bot?.decisions||[]).find(d=>d.ticker===r.ticker);
    const edge=decision?.score;
    const elig=analysis?.eligibility;
    const rt=app.bot?.runtime||{};
    let blocker=rt[`enable_${r.asset.toLowerCase()}`]===false?"ASSET DISABLED IN LIVE SETTINGS":
      r.market_type!=="15m"&&rt.enable_threshold_markets===false?"HOURLY / RANGES DISABLED IN LIVE SETTINGS":"MODEL NOT RUN";
    if(decision) blocker=`${decision.action.toUpperCase()} ${decision.side.toUpperCase()} · ${decision.strategy.toUpperCase()} · ${decision.reason}`;
    else if(elig?.eligible) blocker=`READY · ${(elig.strategy||"").toUpperCase()} ${(elig.side||"").toUpperCase()}`;
    else if(elig?.diagnostics?.length){const ranked=[...elig.diagnostics].sort((a,b)=>(decisionScore(b)??-99)-(decisionScore(a)??-99));
      const d=ranked[0]||{}; blocker=activeBlockers(d)[0]||"NO QUALIFYING SETUP";}
    return `<article class="market-card ${r.asset.toLowerCase()}" style="--asset-color:${ASSET_COLORS[r.asset]||'#c8ff3d'}" data-ticker="${esc(r.ticker)}">
      <div class="asset">${r.asset}</div><div class="contract">${esc(r.ticker)} · ${r.market_type.toUpperCase()}</div>
      <div class="market-price"><div class="target"><small>TARGET</small><strong>${contractLabel(r)}</strong></div>
      <div class="odds"><small>YES / NO ASK</small><strong>${cents(r.yes_ask)} / ${cents(r.no_ask)}</strong></div></div>
      <div class="foot"><span>${secondsLabel(r.close_time?(Date.parse(r.close_time)-Date.now())/1000:r.seconds_to_close)} TO CLOSE</span><span class="edge-chip ${edge>=.035?"hot":""}">${edge==null?"MODEL —":`${decision?.strategy==="price_only"?"TARGET NET":esc((decision?.strategy||"score").toUpperCase())} ${(edge*100).toFixed(1)}¢/contract`}</span></div>
      <div class="blocker-line">${esc(blocker)}</div>
    </article>`
  }).join("");
  $$(".market-card",grid).forEach(card=>card.onclick=()=>selectAnalysis(card.dataset.ticker));
}

function renderBot(){
  const b=app.bot;if(!b)return;
  $("#cashValue").textContent=money(b.cash);$("#allocationValue").textContent=money(b.allocated_capital);
  $("#exposureValue").textContent=money(b.pnl?.open_exposure);$("#positionCount").textContent=`${b.pnl?.open_positions||0} positions`;
  const sp=$("#sessionPnl");sp.textContent=`${(+b.pnl?.session_pnl||0)>=0?"+":""}${money(b.pnl?.session_pnl||0)}`.replace("+$","+$");sp.className=(+b.pnl?.session_pnl||0)>=0?"positive":"negative";
  const es=$("#engineState");
  if(b.killed){es.textContent="KILLED";es.style.color="var(--red)";$("#engineSub").textContent=b.kill_reason||"persistent kill switch"}
  else if(b.running&&b.entries_enabled){const priceOnly=b.runtime?.profit_mode==="price_only",exhausted=!priceOnly&&b.jev_budget?.budget_exhausted,decisions=b.decisions||[],buys=decisions.filter(d=>d.action==="buy").length,deferred=decisions.filter(d=>d.action==="wait"&&(d.blockers||[]).some(x=>/deferred|older than 2 seconds/i.test(x))).length,negative=decisions.filter(d=>d.action==="wait"&&Number(d.score)<0).length;es.textContent=exhausted?(b.runtime?.local_value_enabled?"LOCAL VALUE":"JEV BUDGET WAIT"):buys?"BUY SIGNAL":["fast_swing","jev_direct","price_only"].includes(b.runtime?.profit_mode)?"WATCHING":"SCANNING";es.style.color="var(--green)";$("#engineSub").textContent=exhausted?"paid model allowance exhausted · local checks and exits continue":buys?`${buys} qualifying buy signal${buys===1?"":"s"} · exits monitored separately`:priceOnly?`watching ${(b.tracked_markets||[]).length} markets · live contract quotes only · 0 buy signals`:decisions.length?`${["fast_swing","jev_direct"].includes(b.runtime?.profit_mode)?"watching":"scanning"} ${(b.tracked_markets||[]).length} markets · 0 buy signals · ${deferred} refresh waits · ${negative} last modeled values negative`:["fast_swing","jev_direct"].includes(b.runtime?.profit_mode)?"watching live market moves · waiting for first decision":"scanning markets · waiting for first decision"}
  else if(b.running){es.textContent="MANAGING";es.style.color="var(--cyan)";$("#engineSub").textContent="entries paused / exits still active"}
  else{es.textContent="STOPPED";es.style.color="";$("#engineSub").textContent="production-only"}
  const ks=$("#killStatus");ks.className=`kill-status${b.killed?" killed":""}`;ks.querySelector("span").textContent=b.killed?`KILLED · ${b.kill_reason}`:"NOT KILLED";
  const dot=$("#systemDot").parentElement;dot.className=`system-pill ${b.real_money_armed?(b.killed?"danger":"online"):"danger"}`;$("#systemText").textContent=b.real_money_armed?"PROD ARMED":"NOT ARMED";
  const rt=b.runtime||{};if(!app.settingsLoaded){loadSettings(rt);app.settingsLoaded=true}
  const direct=rt.profit_mode==="jev_direct",priceOnly=rt.profit_mode==="price_only",killPct=Math.round((rt.pot_kill_pct??.10)*100);
  $("#capitalLossKillText").textContent=direct||priceOnly?`${killPct}%`:"90%";
  $(".survival-panel h3").textContent=priceOnly?`PRICE ONLY · KILL AT ${killPct}% OF THE POT`:direct?`JEV DIRECT · KILL AT ${killPct}% OF THE POT`:"THE BOT DIES AT 90% OF ALLOTTED CAPITAL.";
  $(".survival-panel > p").textContent=priceOnly?`New entries stop after the session loses ${killPct}% of allotted capital. Open positions are not sold below their entry price. Reset starts a fresh loss baseline.`:(direct?`New entries stop after the session loses ${killPct}% of allotted capital. Open positions remain monitored for exits. Losses can exceed the threshold if prices move or exits cannot fill.`:"The bot stops after the session loses 90% of allotted capital. Reset starts a fresh loss baseline.");
  const ratio=b.cash>0?Math.min(100,b.allocated_capital/b.cash*100):0;$("#allocationBar").style.width=`${ratio}%`;$("#allocationCaption").textContent=`${ratio.toFixed(1)}% of live cash ceiling`;
  renderCandidates(b.decisions||[]);renderPositions((b.positions||[]).filter(p=>p.status==="open"));renderJournal(b.journal||[]);renderAnalyses(b.analyses||{});renderPnl(b);renderJevUsage(b);
  const rs=b.kalshi_rate||{},ms=b.cf_feed?.kalshi_market||{};
  const cfLive=b.cf_feed?.assets_live_ready??b.cf_feed?.assets_ready??0,cf5=b.cf_feed?.assets_5hz_ready??0,cfTotal=b.cf_feed?.assets_total||ASSETS.length;
  $("#apiStats").textContent=`KALSHI WS ${ms.connected?"LIVE":"DOWN"} · BOOKS ${ms.books_ready||0}/${ms.subscribed_markets||0} · CF RTI READY ${cfLive}/${cfTotal} · 5HZ ${cf5}/${cfTotal} · EVENT TS ms · REQUESTS ${rs.requests||0} · 429s ${rs["429s"]||0}`;
  const pipe=b.pipeline||{},pos=b.position_monitor||{},enabled=ASSETS.filter(a=>rt[`enable_${a.toLowerCase()}`]!==false).length;$("#pipelineStats").textContent=priceOnly?`${(pipe.phase||"idle").toUpperCase()} · ${pipe.completed||0}/${pipe.total||0} books checked · tracking ${(b.tracked_markets||[]).length}/${enabled} enabled markets · scan ${num(pipe.cycle_seconds,2)}s · exit checks ${num(pos.last_cycle_seconds,3)}s · Jev off`:`${(pipe.phase||"idle").toUpperCase()} · ${pipe.completed||0}/${pipe.total||0} complete · tracking ${(b.tracked_markets||[]).length}/${enabled} enabled markets · scan ${num(pipe.cycle_seconds,2)}s · exit checks ${num(pos.last_cycle_seconds,3)}s · last Jev ${pipe.last_model_latency_seconds==null?"not called":num(pipe.last_model_latency_seconds,3)+"s"} · ${pipe.local_candidates||0} local / ${pipe.paid_candidates||0} Jev candidates`;
  const scout=b.jev_scout||{},scoutStatus=$("#jevScoutStatus");
  scoutStatus.hidden=!direct;
  if(direct){const markets=Object.entries(scout.markets||{});scoutStatus.textContent=b.jev_support_version?`LOCAL SCOUT · ${markets.length} checked · shortlist: ${(scout.shortlist||[]).join(", ")||"none"}. ${markets.filter(([ticker])=>!(scout.shortlist||[]).includes(ticker)).map(([ticker,row])=>`${ticker}: ${row.blocker||(row.sides||[]).find(side=>side.blockers?.length)?.blockers[0]||"outside top two"}`).join(" · ")}`:"Restart the server to load Jev Supported.";}
  renderTape();renderMarketBoard();
}

function loadSettings(rt){
  $("#enableLocalValue").checked=!!rt.local_value_enabled;
  $("#jevCostDay").value=rt.jev_max_cost_day??.25;$("#jevCallSpacing").value=rt.jev_min_call_interval_seconds??10;$("#jevMarketSpacing").value=rt.jev_min_market_interval_seconds??30;
  $("#swingMaxHold").value=rt.swing_max_hold_seconds??240;$("#profitMode").value=rt.profit_mode||"standard";app.allocationMode=rt.allocation_mode||"usd";$("#allocationInput").value=rt.allocation_value??15;$("#maxTradeFraction").value=((rt.max_trade_fraction??.40)*100).toFixed(0);$("#minEdge").value=((rt.min_robust_edge??.020)*100).toFixed(1);$("#takeProfit").value=((rt.take_profit_pct??.14)*100).toFixed(0);$("#stopLoss").value=((rt.stop_loss_pct??.22)*100).toFixed(0);$("#trailStart").value=((rt.trailing_activation_pct??.09)*100).toFixed(0);$("#trailGiveback").value=((rt.trailing_giveback_pct??.04)*100).toFixed(0);$("#swingMinProbability").value=((rt.swing_min_probability??.58)*100).toFixed(0);$("#swingMinEdge").value=((rt.swing_min_edge??.012)*100).toFixed(1);$("#swingTargetMove").value=((rt.swing_target_move??.12)*100).toFixed(0);$("#swingStopMove").value=((rt.swing_stop_move??.05)*100).toFixed(0);$("#potKillPct").value=((rt.pot_kill_pct??.10)*100).toFixed(0);$("#jevCallsHour").value=rt.jev_max_calls_hour??0;$("#jevCallsDay").value=rt.jev_max_calls_day??0;for(const asset of ASSETS){const control=$(assetToggleId(asset));if(control)control.checked=rt[`enable_${asset.toLowerCase()}`]!==false}$("#priceContracts").value=String(rt.price_contracts??"max").toLowerCase()==="max"?"max":String(rt.price_contracts);$("#enableThreshold").checked=!!rt.enable_threshold_markets;$("#enableSwing").checked=rt.swing_enabled!==false;setAllocationMode(app.allocationMode);renderModeControls()
}
function renderModeControls(){
  const direct=$("#profitMode").value==="jev_direct",priceOnly=$("#profitMode").value==="price_only",laya=$("#profitMode").value==="laya_book";
  $$(".capital-panel .control-grid:not(.jev-api-controls):not(.price-only-controls), .capital-panel .toggles label:has(#enableSwing), .capital-panel .toggles label:has(#enableLocalValue), .advanced-mode-info, #unlimitedJev").forEach(el=>el.hidden=direct||priceOnly||laya);
  $$(".jev-api-controls, .jev-budget-card, #jevUsageLine, #jevCostImpact").forEach(el=>el.hidden=priceOnly||laya);
  $$(".price-only-controls").forEach(el=>el.hidden=!priceOnly);
  const potKill=$("#potKillControl"); if(potKill) potKill.hidden=!(direct||priceOnly);
  $("#priceModeInfo").hidden=!priceOnly;
  $("#directModeInfo").hidden=!direct;
  $("#layaModeInfo").hidden=!laya;
}
function setAllocationMode(mode){app.allocationMode=mode;$$('.mode-btn').forEach(b=>b.classList.toggle('active',b.dataset.mode===mode));$("#allocationPrefix").textContent=mode==="usd"?"$":"";$("#allocationSuffix").textContent=mode==="percent"?"%":""}

function renderCandidates(rows){
  const buys=rows.filter(r=>r.action==="buy").length;$("#candidateCount").textContent=`${buys}/${rows.length}`;const body=$("#candidateRows");if(!rows.length){body.innerHTML='<tr><td colspan="8" class="empty-cell">WAITING FOR THE FIRST DECISIONS.</td></tr>';return}
  body.innerHTML=rows.map(c=>{const score=c.score!=null&&Number.isFinite(+c.score)?`${+c.score>=0?"+":""}${(+c.score*100).toFixed(1)}¢/contract`:"—";const age=Math.max(0,Date.now()/1000-(c.created_ts||Date.now()/1000));const velocity=Number.isFinite(+c.expected_net_per_minute)&&+c.expected_net_per_minute>0?` · ${money(c.expected_net_per_minute)}/modeled min`:"";const detail=`${age>2?`SNAPSHOT ${age.toFixed(0)}s AGO · `:""}${esc(c.reason||"")}${c.action==="buy"&&c.estimated_qty?` · ${c.strategy==="price_only"?"target net ":""}${money(c.expected_net_usd)} / ${c.estimated_qty} contracts${velocity}`:""}`;return `<tr class="decision-${esc(c.action)}"><td><b>${esc(c.asset)}</b></td><td>${esc(marketIdentity(c))}<br><small>${esc(c.ticker)}</small></td><td><b>${age>2&&c.action==="buy"?"PRIOR BUY":esc(c.action.toUpperCase())} · ${c.signal_source==="local_quant"?"LOCAL VALUE":(c.strategy==="price_only"?"PRICE ONLY":esc((c.strategy||"settlement").toUpperCase()))}</b></td><td><span class="side-pill ${c.side}">${esc(c.side.toUpperCase())}</span></td><td>${c.strategy==="price_only"?"—":pct(c.probability)}</td><td>${cents(c.ask)}</td><td class="edge-text ${+c.score<0?"negative":""}">${score}<br><small>${detail}</small></td><td>${secondsLabel(c.seconds_to_close-Math.max(0,Date.now()/1000-(c.created_ts||Date.now()/1000)))}</td></tr>`}).join("")
}
function renderPositions(rows){
  $("#openPositionCount").textContent=rows.length;const wrap=$("#positionCards");if(!rows.length){wrap.innerHTML='<div class="empty-state compact">NO BOT-MANAGED POSITIONS.</div>';return}
  wrap.innerHTML=rows.map(p=>`<article class="position-card"><div class="top"><div><div class="asset">${esc(p.asset)}</div><small>${esc(marketIdentity(p))}<br>${esc(p.ticker)} · ${esc(p.side).toUpperCase()} · ${p.strategy==="price_only"?"PRICE ONLY":esc((p.strategy||"settlement").toUpperCase())}</small></div><div class="pnl-value ${(+p.last_mark_pnl||0)>=0?"positive":"negative"}">${(+p.last_mark_pnl||0)>=0?"+":""}${money(p.last_mark_pnl||0)}</div></div><div class="mini-grid"><div><small>QTY</small><strong>${num(p.qty,0)}</strong></div><div><small>ENTRY</small><strong>${cents(p.entry_price)}</strong></div><div><small>BID NOW</small><strong>${cents(p.last_bid)}</strong></div><div><small>${p.strategy==="price_only"?"SELL":"FAIR"}</small><strong>${p.strategy==="price_only"?"98¢ OR STOP":pct(p.model_probability)}</strong></div></div><button class="btn ghost close-position" data-id="${p.id}">CASH OUT NOW</button></article>`).join("");
  $$(".close-position",wrap).forEach(b=>b.onclick=()=>closePosition(+b.dataset.id))
}
function jevCap(n){n=+n; return !Number.isFinite(n)||n<=0?"∞":String(n)}
function renderJevUsage(bot){
  const j=bot?.jev_budget||{}; const line=$("#jevUsageLine"); if(!line) return;
  const hour=jevCap(j.max_calls_hour), day=jevCap(j.max_calls_day);
  const spent=Number(j.cost_24h||0), limit=Number(j.max_cost_24h||0), used=limit>0?spent/limit*100:0;
  $("#jevSpent").textContent=`$${spent.toFixed(4)}`;
  $("#jevRemaining").textContent=limit>0?`$${Math.max(0,limit-spent).toFixed(4)}`:"Unlimited";
  $("#jevSavedLimit").textContent=limit>0?money(limit):"Unlimited";
  $("#jevBudgetProgress").value=Math.min(100,used);
  $("#jevBudgetState").textContent=j.budget_exhausted?"EXHAUSTED FOR NEXT CALL":limit>0?"WITHIN BUDGET":"NO SPENDING CAP";
  $("#jevBudgetPercent").textContent=limit>0?`${used.toFixed(1)}% used · rolling 24 hours${j.budget_exhausted?" · remaining allowance cannot fund the next reserved call":""}`:"Unlimited spending selected · usage still tracked";

  line.textContent=`API COST $${Number(j.cost_24h||0).toFixed(4)} / ${j.max_cost_24h>0?money(j.max_cost_24h):"NO USD CAP"} · rolling 24h since activation · ${j.calls_hour||0}/${hour} calls this hour · ${j.min_call_interval_seconds||0}s global / ${j.min_market_interval_seconds||0}s per market${j.budget_exhausted?` · PAID BUDGET EXHAUSTED${j.next_budget_release_ts?` · next budget release ${new Date(j.next_budget_release_ts*1000).toLocaleString()}`:""}`:""}`;
  $("#jevCostImpact").textContent=`Today: trading ${money(bot.pnl?.daily_pnl)} · model cost ${money(j.cost_day)} · combined ${money((bot.pnl?.daily_pnl||0)-(j.cost_day||0))}. Model costs are reported or estimated; ${j.unconfirmed_calls_24h||0} calls have unconfirmed charges.`;
}
function renderJournal(rows){const wrap=$("#journalRows");if(!rows.length){wrap.innerHTML='<div class="empty-state">NO EVENTS YET.</div>';return}wrap.innerHTML=rows.slice(0,70).map(r=>`<div class="journal-row ${esc(r.kind)} ${esc(r.level)}"><time>${new Date(r.ts*1000).toLocaleTimeString()}</time><b>${esc(String(r.kind).toUpperCase())}</b><span>${esc(r.message)}</span></div>`).join("")}

function pnlBook(bot){
  const closed=(bot.positions||[]).filter(p=>p.status==="closed" && Number.isFinite(+p.exit_ts));
  closed.sort((a,b)=>+a.exit_ts-+b.exit_ts);
  let cum=0, made=0, lost=0;
  const points=[{t:closed.length?+closed[0].exit_ts-1:Date.now()/1000, v:0}];
  for(const p of closed){
    const n=+p.realized_pnl||0;
    if(n>=0) made+=n; else lost+=n;
    cum+=n;
    points.push({t:+p.exit_ts, v:cum, trade:n});
  }
  const open=(bot.positions||[]).filter(p=>p.status==="open");
  const mark=open.reduce((s,p)=>s+(+p.last_mark_pnl||0),0);
  if(open.length) points.push({t:Date.now()/1000, v:cum+mark, trade:mark, open:true});
  return {points, made, lost, net:cum+mark, trades:closed.length, open:open.length};
}

function renderPnl(bot){
  const book=pnlBook(bot||{});
  const made=$("#pnlMade"), lost=$("#pnlLost"), net=$("#pnlNet");
  const signed=v=>{const n=+v||0; return `${n>0?"+":n<0?"-":""}$${Math.abs(n).toFixed(2)}`};
  if(made) made.textContent=signed(book.made);
  if(lost) lost.textContent=signed(book.lost);
  if(net){net.textContent=signed(book.net); net.className=book.net>=0?"positive":"negative"}
  const count=$("#pnlTradeCount");
  if(count) count.textContent=book.trades?`${book.trades} CLOSED${book.open?` · ${book.open} OPEN MARK`:""}`:"NO TRADES YET";
  const cutoff=Date.now()/1000-app.pnlWindow;
  const before=book.points.filter(p=>p.t<cutoff).at(-1);
  const visible=app.pnlWindow?book.points.filter(p=>p.t>=cutoff):book.points;
  if(app.pnlWindow)visible.unshift({t:cutoff,v:before?.v||0});
  visible.push({t:Date.now()/1000,v:book.net});
  drawPnlChart(visible);
}

function drawPnlChart(points){
  const c=$("#pnlChart"); if(!c) return;
  const ctx=c.getContext("2d"), rect=c.getBoundingClientRect(), dpr=devicePixelRatio||1;
  const w=Math.max(320, rect.width||c.clientWidth||800), h=Math.max(180, rect.height||280);
  c.width=w*dpr; c.height=h*dpr; ctx.setTransform(dpr,0,0,dpr,0,0);
  ctx.clearRect(0,0,w,h);
  const padL=54, padR=16, padT=18, padB=28;
  const plotW=w-padL-padR, plotH=h-padT-padB;
  if(!points || points.length<2){
    ctx.fillStyle="#646b69"; ctx.font="11px Inter, sans-serif"; ctx.fillText("WAITING FOR THE FIRST CLOSED TRADE", padL, h/2);
    return;
  }
  const vals=points.map(p=>p.v);
  let min=Math.min(0,...vals), max=Math.max(0,...vals);
  if(max-min<0.5){min-=0.5; max+=0.5}
  const span=max-min||1;
  const t0=points[0].t,t1=points.at(-1).t;
  const x=i=>padL+(points[i].t-t0)/Math.max(1,t1-t0)*plotW;
  const y=v=>padT+(max-v)/span*plotH;
  ctx.strokeStyle="rgba(120,130,128,.16)"; ctx.lineWidth=1;
  ctx.beginPath(); ctx.moveTo(padL,y(0)); ctx.lineTo(w-padR,y(0)); ctx.stroke();
  ctx.fillStyle="#5f6764"; ctx.font="10px Inter, sans-serif"; ctx.textAlign="right";
  if(Math.abs(max)>0.05) ctx.fillText((max>=0?"+":"")+money(max), padL-8, y(max)+4);
  ctx.fillText("$0", padL-8, y(0)<=padT+8?y(0)+12:y(0)-6);
  if(Math.abs(min)>0.05 && Math.abs(y(min)-y(0))>14) ctx.fillText(money(min), padL-8, y(min)-2);
  ctx.textAlign="left";
  ctx.globalAlpha=.16; ctx.fillStyle="#ff455d";
  ctx.beginPath(); ctx.moveTo(x(0), y(Math.min(0, points[0].v)));
  for(let i=0;i<points.length;i++) ctx.lineTo(x(i), y(Math.min(0, points[i].v)));
  ctx.lineTo(x(points.length-1), y(0)); ctx.closePath(); ctx.fill();
  ctx.fillStyle="#88ff9c"; ctx.beginPath(); ctx.moveTo(x(0), y(Math.max(0, points[0].v)));
  for(let i=0;i<points.length;i++) ctx.lineTo(x(i), y(Math.max(0, points[i].v)));
  ctx.lineTo(x(points.length-1), y(0)); ctx.closePath(); ctx.fill();
  ctx.globalAlpha=1;
  for(let i=1;i<points.length;i++){
    const win=(points[i].trade||0)>=0;
    ctx.strokeStyle=win?"#88ff9c":"#ff455d"; ctx.lineWidth=2;
    ctx.beginPath(); ctx.moveTo(x(i-1), y(points[i-1].v)); ctx.lineTo(x(i), y(points[i-1].v)); ctx.lineTo(x(i), y(points[i].v)); ctx.stroke();
  }
  points.forEach((p,i)=>{
    if(i===0) return;
    ctx.fillStyle=p.open?"#c8ff3d":(p.trade>=0?"#88ff9c":"#ff455d");
    ctx.beginPath(); ctx.arc(x(i), y(p.v), p.open?4:3, 0, Math.PI*2); ctx.fill();
  });
  ctx.fillStyle="#5f6764"; ctx.font="10px Inter, sans-serif";
  const first=new Date(points[0].t*1000), last=new Date(points.at(-1).t*1000);
  const label=d=>d.toLocaleTimeString([], {hour:"numeric", minute:"2-digit"});
  ctx.fillText(label(first), padL, h-8);
  ctx.textAlign="right"; ctx.fillText(label(last), w-padR, h-8);
}
function renderTape(){
  const decisions=app.bot?.decisions||[];const t=[];for(const a of ASSETS){const d=decisions.find(x=>x.asset===a);t.push(d?`${a} ${d.action.toUpperCase()} ${d.side.toUpperCase()} · ${d.strategy.toUpperCase()} ${d.score==null?"—":(d.score*100).toFixed(1)+"¢"}`:`${a} · ${app.bot?.runtime?.profit_mode==="price_only"?"BOOK":"MODEL"} PENDING`)}const feed=app.bot?.cf_feed||{},cfTotal=feed.assets_total||ASSETS.length;t.push(`CF RTI READY ${feed.assets_live_ready??feed.assets_ready??0}/${cfTotal} · 5HZ ${feed.assets_5hz_ready??0}/${cfTotal}`);t.push(app.bot?.runtime?.profit_mode==="price_only"?"JEV OFF · PRICE ONLY":`JEV ${app.bot?.jev_budget?.calls_hour||0}/${jevCap(app.bot?.jev_budget?.max_calls_hour)} CALLS/H`);t.push(`EXPOSURE ${money(app.bot?.pnl?.open_exposure||0)} / ${money(app.bot?.allocated_capital||0)}`);const s=t.map(x=>`<span>${esc(x)}</span><b>◆</b>`).join("");$("#tickerTape").innerHTML=s+s
}

function renderAnalyses(map){
  const sel=$("#analysisSelect");const current=app.selectedTicker;const keys=Object.keys(map);sel.innerHTML='<option value="">Select tracked market</option>'+keys.map(k=>`<option value="${esc(k)}">${esc(k)}</option>`).join('');if(current&&map[current])sel.value=current;else if(keys.length){app.selectedTicker=keys[0];sel.value=keys[0]}renderSelectedAnalysis()
}
function selectAnalysis(ticker){app.selectedTicker=ticker;const sel=$("#analysisSelect");if([...sel.options].some(o=>o.value===ticker)){sel.value=ticker;renderSelectedAnalysis();document.querySelector('#models').scrollIntoView({behavior:'smooth'})}else toast('This market has not received an autopilot model snapshot yet.')}
function renderSelectedAnalysis(){const a=app.bot?.analyses?.[app.selectedTicker];if(!a)return clearAnalysis();if(a.execution_mode==="price_only"){clearAnalysis();$("#chartAsset").textContent=a.asset;$("#chartTicker").textContent=a.ticker;$("#chartPrice").textContent="PRICE ONLY";$("#probArc").style.strokeDashoffset="302";$("#eligibilityValue").textContent=a.eligibility?.eligible?"ABOVE 90¢":"WAITING FOR AN ASK ABOVE 90¢";$("#eligibilityNote").textContent=(a.eligibility?.diagnostics||[]).map(d=>`${d.side.toUpperCase()}: ${(d.price_only_blockers||[])[0]||"ask is not above 90¢"}`).join(" · ");$("#sourceValue").textContent="KALSHI ASK ABOVE 90¢";$("#sourceNote").textContent="No Jev or forecast calls in this mode";$("#forecastTarget").textContent="98¢";$("#forecastSeconds").textContent=secondsLabel(a.seconds_to_expiry-Math.max(0,Date.now()/1000-(a.created_ts||Date.now()/1000)));$("#forecastSide").textContent=(a.eligibility?.diagnostics||[]).find(d=>d.price_only_ready)?.side?.toUpperCase()||"—";drawPriceChart(a);return}$("#chartAsset").textContent=a.asset;$("#chartTicker").textContent=a.ticker;$("#chartPrice").textContent=price(a.price?.latest,a.asset);$("#modelProbability").textContent=pct(a.model_p_above);$("#quantProbability").textContent=pct(a.quant_p_above);$("#jevProbability").textContent=a.jev_p_above==null?"—":pct(a.jev_p_above);$("#jevWeight").textContent=pct(a.jev_weight_used);$("#marketProbability").textContent=pct(a.market_p_above);$("#marketWeight").textContent=pct(a.market_weight_used);$("#regimeValue").textContent=(a.state_digest?.regime||"—").replaceAll('_',' ').toUpperCase();$("#setupValue").textContent=num(a.state_digest?.setup_quality,1)+" / 4";$("#reliabilityValue").textContent=num(a.state_digest?.data_reliability,1)+" / 4";$("#swingYesValue").textContent=a.state_digest?.yes_swing_probability==null?"—":pct(a.state_digest.yes_swing_probability);$("#swingNoValue").textContent=a.state_digest?.no_swing_probability==null?"—":pct(a.state_digest.no_swing_probability);const el=a.eligibility||{};$("#eligibilityValue").textContent=(Date.now()/1000-(a.created_ts||0)>2)?"MODEL SNAPSHOT · REFRESH REQUIRED":el.eligible?`READY · ${(el.strategy||"").toUpperCase()} ${(el.side||"").toUpperCase()}`:"BLOCKED";let reasons=[];[...(el.diagnostics||[])].sort((x,y)=>(decisionScore(y)??-99)-(decisionScore(x)??-99)).forEach(d=>{activeBlockers(d).slice(0,2).forEach(x=>{if(!reasons.includes(x))reasons.push(x)})});$("#eligibilityNote").textContent=el.eligible?(el.reason||""):reasons.slice(0,3).join(" · ")||"No qualifying setup";$("#sourceValue").textContent=a.price?.source||"—";const sourceFlag=a.price?.exact_cf_5hz?"EXACT CF RTI 5 HZ · ":(a.price?.exact_cf_live?"EXACT CF RTI 1 HZ · ":(a.price?.proxy?"PROXY · ":"NON-LIVE REFERENCE · "));$("#sourceNote").textContent=sourceFlag+(a.price?.note||"");$("#forecastP05").textContent=price(a.forecast?.p05,a.asset);$("#forecastP50").textContent=price(a.forecast?.p50,a.asset);$("#forecastP95").textContent=price(a.forecast?.p95,a.asset);$("#forecastTarget").textContent=contractLabel(a);$("#forecastSeconds").textContent=secondsLabel(a.seconds_to_expiry-Math.max(0,Date.now()/1000-(a.created_ts||Date.now()/1000)));$("#forecastSide").textContent=(a.best_side||"—").toUpperCase();const arc=$("#probArc"),circ=302,p=Math.max(0,Math.min(1,+a.model_p_above||0));arc.style.strokeDashoffset=String(circ*(1-p));drawPriceChart(a)}
function clearAnalysis(){["#chartAsset","#chartTicker","#chartPrice","#modelProbability","#quantProbability","#jevProbability","#jevWeight","#marketProbability","#marketWeight","#regimeValue","#setupValue","#reliabilityValue","#swingYesValue","#swingNoValue","#eligibilityValue","#eligibilityNote","#sourceValue","#sourceNote","#forecastP05","#forecastP50","#forecastP95","#forecastTarget","#forecastSeconds","#forecastSide"].forEach(q=>$(q).textContent="—");drawPriceChart(null)}

function drawPriceChart(a){
  const c=$("#priceChart"),ctx=c.getContext('2d'),rect=c.getBoundingClientRect(),dpr=devicePixelRatio||1;
  const w=Math.max(320,rect.width),h=Math.max(240,rect.height),left=78,right=w-16,top=20,bottom=h-30;
  c.width=w*dpr;c.height=h*dpr;ctx.setTransform(dpr,0,0,dpr,0,0);ctx.clearRect(0,0,w,h);
  const live=app.live?.asset===a?.asset?app.live:null,now=Date.now()/1000,start=now-app.chartWindow;
  const hist=(live?.history||a?.history||[]).filter(p=>p.t>=start&&p.t<=now&&Number.isFinite(+p.p));
  ctx.font='11px Inter, sans-serif';ctx.fillStyle='#899591';
  if(!hist.length){$("#chartLiveStatus").textContent="NO TICKS IN SELECTED WINDOW";ctx.fillText('Waiting for observations in this time window',left,h/2);return}
  let min=Math.min(...hist.map(p=>+p.p)),max=Math.max(...hist.map(p=>+p.p));
  const pad=(max-min)*.15||Math.abs(max)*.00001||1;min-=pad;max+=pad;
  const x=t=>left+(t-start)/app.chartWindow*(right-left),y=v=>bottom-(v-min)/(max-min)*(bottom-top);
  for(let i=0;i<=4;i++){const v=min+(max-min)*i/4,yy=y(v);ctx.strokeStyle='rgba(120,130,128,.18)';ctx.beginPath();ctx.moveTo(left,yy);ctx.lineTo(right,yy);ctx.stroke();ctx.textAlign='right';ctx.fillText(price(v),left-8,yy+4)}
  for(let i=0;i<=4;i++){ctx.textAlign=i===0?'left':i===4?'right':'center';const t=start+app.chartWindow*i/4;ctx.fillText(new Date(t*1000).toLocaleTimeString(),x(t),h-8)}
  ctx.strokeStyle=ASSET_COLORS[a?.asset]||'#5be8ff';ctx.lineWidth=2;ctx.beginPath();let prev=null;
  hist.forEach(p=>{if(!prev||p.t-prev.t>5)ctx.moveTo(x(p.t),y(p.p));else ctx.lineTo(x(p.t),y(p.p));prev=p});ctx.stroke();
  if(a?.threshold>=min&&a.threshold<=max){ctx.setLineDash([4,4]);ctx.strokeStyle='#c8ff3d';ctx.beginPath();ctx.moveTo(left,y(a.threshold));ctx.lineTo(right,y(a.threshold));ctx.stroke();ctx.setLineDash([])}
  const age=Math.max(0,now-hist.at(-1).t);$("#chartPrice").textContent=price(hist.at(-1).p);
  const fresh=live?.feed?.cf_stream_connected&&age<=2;
  $("#chartLiveStatus").textContent=`${fresh?'LIVE':'STALE'} · latest tick ${age.toFixed(1)}s ago · ${hist.length} observations`;
  c.onmousemove=e=>{const t=start+(e.offsetX-left)/(right-left)*app.chartWindow;const pt=hist.reduce((best,p)=>Math.abs(p.t-t)<Math.abs(best.t-t)?p:best,hist[0]);c.title=`${new Date(pt.t*1000).toLocaleTimeString()} · ${price(pt.p)}`};
}
async function pollLive(){
  if(app.liveBusy)return;const a=app.bot?.analyses?.[app.selectedTicker];if(!a)return;
  const windowSeconds=app.chartWindow;
  app.liveBusy=true;
  try{const d=await api(`/api/live?asset=${encodeURIComponent(a.asset)}&ticker=${encodeURIComponent(a.ticker)}&seconds=${windowSeconds}`);if(app.selectedTicker!==a.ticker||app.chartWindow!==windowSeconds)return;app.live=d;drawPriceChart(a);
    const b=d.book;$("#liveBook").textContent=b?`YES ${cents(b.yes_bid)} / ${cents(b.yes_ask)} · NO ${cents(b.no_bid)} / ${cents(b.no_ask)} · ${b.market_stream_connected&&b.book_consistent?'CONNECTED':'STALE'} · quote age ${num(b.quote_event_age_ms,0)} ms`:'Waiting for live book';
  }catch(e){$("#chartLiveStatus").textContent='LIVE FEED UNAVAILABLE'}finally{app.liveBusy=false}
}

async function refreshBoard(){if(app.boardBusy)return;app.boardBusy=true;try{const d=await api('/api/markets');app.board=d.board;renderMarketBoard()}catch(e){toast(e.message,true)}finally{app.boardBusy=false}}
async function poll(){if(app.pollBusy)return;app.pollBusy=true;try{const d=await api('/api/bot/status');app.bot=d.bot;renderBot();if(app.scout)renderUniversal(app.scout)}catch(e){$("#systemText").textContent='BACKEND ERROR';$("#systemDot").parentElement.className='system-pill danger'}finally{app.pollBusy=false}}
async function persistApiBudget(){
  const input=$("#jevCostDay"), button=$("#saveJevBudget"), feedback=$("#jevBudgetFeedback");
  const limit=Number(input.value);
  if(input.value.trim()===""||!Number.isFinite(limit)||limit<0){feedback.textContent="Enter a budget of zero or more. Zero means unlimited.";return}
  const settings={jev_max_cost_day:limit};
  for(const [id,key] of [["jevCallsHour","jev_max_calls_hour"],["jevCallsDay","jev_max_calls_day"],["jevCallSpacing","jev_min_call_interval_seconds"],["jevMarketSpacing","jev_min_market_interval_seconds"]]){
    const field=$("#"+id), value=Number(field.value);
    if(field.value.trim()===""||!Number.isFinite(value)||value<0||(key.includes("max_calls")&&!Number.isInteger(value))){feedback.textContent="Enter nonnegative limits; call counts must be whole numbers.";return}
    settings[key]=value;
  }
  button.disabled=true;
  try{const d=await api('/api/bot/settings',{method:'POST',body:JSON.stringify({confirmation:'APPLY LIVE SETTINGS',settings})});app.bot=d.bot;renderBot();feedback.textContent=`Saved all API limits: ${limit>0?money(limit)+" per rolling 24 hours":"unlimited API spending"}. Existing usage is retained.`;}
  catch(e){feedback.textContent=`Could not save: ${e.message}`;}
  finally{button.disabled=false;}
}
async function applySettings(){try{if($("#profitMode").value==="jev_direct"&&!app.bot?.jev_support_version)throw new Error("Restart the server to load Jev Supported before applying it.");if($("#profitMode").value==="price_only"&&app.bot?.runtime?.price_sell_min==null)throw new Error("Restart the dashboard server to load Price Only before applying it.");const contractText=$("#priceContracts").value.trim().toLowerCase();if(contractText!=="max"&&(!Number.isInteger(+contractText)||+contractText<1))throw new Error("Contracts must be a whole number, or max.");const settings={price_contracts:contractText==="max"?"max":String(+contractText),local_value_enabled:$("#enableLocalValue").checked,jev_max_cost_day:+$("#jevCostDay").value,jev_min_call_interval_seconds:+$("#jevCallSpacing").value,jev_min_market_interval_seconds:+$("#jevMarketSpacing").value,jev_economy_mode:app.bot?.runtime?.jev_economy_mode??true,swing_max_hold_seconds:+$("#swingMaxHold").value,profit_mode:$("#profitMode").value,allocation_mode:app.allocationMode,allocation_value:+$("#allocationInput").value,max_trade_fraction:+$("#maxTradeFraction").value/100,min_robust_edge:+$("#minEdge").value/100,take_profit_pct:+$("#takeProfit").value/100,stop_loss_pct:+$("#stopLoss").value/100,trailing_activation_pct:+$("#trailStart").value/100,trailing_giveback_pct:+$("#trailGiveback").value/100,swing_enabled:$("#enableSwing").checked,swing_min_probability:+$("#swingMinProbability").value/100,swing_min_edge:+$("#swingMinEdge").value/100,swing_target_move:+$("#swingTargetMove").value/100,swing_stop_move:+$("#swingStopMove").value/100,pot_kill_pct:+$("#potKillPct").value/100,enable_threshold_markets:$("#enableThreshold").checked,jev_max_calls_hour:Math.max(0,Math.floor(+$("#jevCallsHour").value||0)),jev_max_calls_day:Math.max(0,Math.floor(+$("#jevCallsDay").value||0))};for(const asset of ASSETS)settings[`enable_${asset.toLowerCase()}`]=$(assetToggleId(asset)).checked;const d=await api('/api/bot/settings',{method:'POST',body:JSON.stringify({confirmation:'APPLY LIVE SETTINGS',settings})});app.bot=d.bot;renderBot();toast('Live capital and risk limits updated.')}catch(e){toast(e.message,true)}}
async function startBot(){try{if($("#profitMode").value!==app.bot?.runtime?.profit_mode)throw new Error("Apply the selected Profit Mode before starting live trading.");const phrase=$("#startPhrase").value;const d=await api('/api/bot/start',{method:'POST',body:JSON.stringify({confirmation:phrase})});app.bot=d.bot;$("#startDialog").close();renderBot();toast('Live crypto autopilot started.')}catch(e){toast(e.message,true)}}
async function pauseBot(){try{const d=await api('/api/bot/pause',{method:'POST',body:'{}'});app.bot=d.bot;renderBot();toast('New entries paused. Existing positions are still managed.')}catch(e){toast(e.message,true)}}
async function scanNow(){try{await api('/api/bot/scan',{method:'POST',body:'{}'});toast('Read-only preview queued; it submits no entry orders.')}catch(e){toast(e.message,true)}}
async function killBot(){if(!confirm('Kill new crypto entries now? Open positions are not force-liquidated unless that setting is enabled.'))return;try{const d=await api('/api/bot/kill',{method:'POST',body:JSON.stringify({reason:'manual UI kill switch'})});app.bot=d.bot;renderBot();toast('Persistent kill switch engaged.',true)}catch(e){toast(e.message,true)}}
function resetKill(){$("#resetDialog").showModal()}
async function confirmReset(){try{const d=await api('/api/bot/reset',{method:'POST',body:JSON.stringify({confirmation:'RESET CRYPTO KILL'})});app.bot=d.bot;$("#resetDialog").close();renderBot();toast(d.bot.running?'Kill switch reset. Entries resumed.':'Kill switch reset. Press START LIVE CRYPTO to run again.')}catch(e){toast(e.message,true)}}
async function closePosition(id){const phrase=prompt('Type CLOSE LIVE CRYPTO to send a reduce-only exit at the executable bid.');if(!phrase)return;try{const d=await api('/api/bot/close',{method:'POST',body:JSON.stringify({position_id:id,confirmation:phrase})});app.bot=d.bot;renderBot();toast('Exit request processed.')}catch(e){toast(e.message,true)}}

function bind(){
  $("#chartWindow").onchange=e=>{app.chartWindow=+e.target.value;app.live=null;renderSelectedAnalysis();pollLive()};
  $("#pnlWindow").onchange=e=>{app.pnlWindow=+e.target.value;renderPnl(app.bot)};
  window.addEventListener('resize',()=>{renderSelectedAnalysis();renderPnl(app.bot)});

  $("#profitMode").onchange=()=>{if($("#profitMode").value==="price_only")$("#enableThreshold").checked=true;renderModeControls();if($("#profitMode").value==="laya_book"){toast("LAYA BOOK selected. Apply Live Limits, then use the LAYA BOOK panel.");return}if($("#profitMode").value==="price_only"){toast("Price Only tracks 15-minute contracts and hourly strikes. Apply Live Limits to save.");return}if(["fast_swing","adaptive"].includes($("#profitMode").value)){$("#swingMaxHold").value=60;$("#swingTargetMove").value=8;$("#swingStopMove").value=4;$("#enableSwing").checked=true;toast(`${$("#profitMode").value==="adaptive"?"Adaptive Best-EV":"Fast Swing"} preset prepared. Apply to save; scan to preview.`)}};
  $$('[data-scroll]').forEach(b=>b.onclick=()=>$(b.dataset.scroll).scrollIntoView({behavior:'smooth'}));$("#refreshBoard").onclick=refreshBoard;$$('.mode-btn').forEach(b=>b.onclick=()=>setAllocationMode(b.dataset.mode));$("#applySettings").onclick=applySettings;$("#saveJevBudget").onclick=persistApiBudget;$("#unlimitedJev").onclick=()=>{$("#jevCostDay").value=.25;$("#jevCallSpacing").value=10;$("#jevMarketSpacing").value=30;applySettings()};$("#startBot").onclick=()=>$("#startDialog").showModal();$("#confirmStart").onclick=startBot;$("#pauseBot").onclick=pauseBot;$("#scanNow").onclick=scanNow;$("#killBot").onclick=killBot;$("#resetKill").onclick=resetKill;$("#confirmReset").onclick=confirmReset;$("#analysisSelect").onchange=e=>{app.selectedTicker=e.target.value;renderSelectedAnalysis()};
}

window.addEventListener('DOMContentLoaded',async()=>{initField();bind();setTimeout(()=>$("#boot").classList.add('done'),1100);try{const s=await api('/api/status');$("#systemText").textContent=s.real_money_armed?'PROD ARMED':'NOT ARMED'}catch{}await Promise.allSettled([refreshBoard(),poll(),pollUniversal(),pollLaya()]);app.timer=setInterval(poll,1000);setInterval(pollLive,1000);pollLive();setInterval(refreshBoard,20000);setInterval(pollUniversal,5000);setInterval(pollLaya,2000)});

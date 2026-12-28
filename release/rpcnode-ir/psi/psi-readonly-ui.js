const LT=(fa,en)=>typeof window!=="undefined"&&window.psiL?window.psiL(fa,en):fa;
"use strict";
const HASH=/^(?:0x)?[a-fA-F0-9]{64}$/;
const ADDR=/^T[1-9A-HJ-NP-Za-km-z]{33}$/;
const HEIGHT=/^[0-9]{1,12}$/;
const BASE="/psi/api/v1/psi/";
const SEP=/[\s,;]+/;
const splitIDs=v=>v.trim().split(SEP).filter(Boolean);
const normalizeHash=v=>{if(!HASH.test(v))throw Error(LT("هش تراکنش نامعتبر است.","Invalid transaction hash."));return v.replace(/^0x/,"").toLowerCase();};
function buildPath(kind,value,from,to,include,exclude){
  const v=value.trim();
  if(kind==="block"){if(!HEIGHT.test(v))throw Error(LT("ارتفاع بلوک نامعتبر است.","Invalid block height."));return BASE+"block/"+v;}
  if(kind==="tx") return BASE+"tx/"+normalizeHash(v);
  if(kind!=="graph"||!ADDR.test(v))throw Error(LT("آدرس بومی ترون با T وارد شود.","Enter a native Tron address beginning with T."));
  if(!HEIGHT.test(from)||!HEIGHT.test(to)||BigInt(from)>BigInt(to)||BigInt(to)-BigInt(from)+1n>5000n)throw Error(LT("بازه باید بین ۱ تا ۵۰۰۰ بلوک باشد.","Range must contain 1 to 5,000 blocks."));
  const inc=splitIDs(include),exc=splitIDs(exclude);
  if(inc.length+exc.length>100||[...inc,...exc].some(x=>!ADDR.test(x)))throw Error(LT("فیلتر آدرس نامعتبر یا خارج از سقف ۱۰۰ مورد است.","Invalid address filter or over the 100-address limit."));
  let q=new URLSearchParams({from,to});inc.forEach(x=>q.append("include",x));exc.forEach(x=>q.append("exclude",x));
  return BASE+"graph/"+encodeURIComponent(v)+"?"+q.toString();
}
function amount(raw,decimals){
  if(typeof raw!=="string"||!/^\d+$/.test(raw)||!Number.isInteger(Number(decimals))||Number(decimals)<0||Number(decimals)>30)return "—";
  const d=Number(decimals);if(!d)return BigInt(raw).toString();
  let s=raw.padStart(d+1,"0");return s.slice(0,-d)+"."+s.slice(-d);
}
function parseFile(text){
  let v=text.replace(/^\uFEFF/,"").split(/[\s,;]+/).map(x=>x.trim().replace(/^"|"$/g,"")).filter(Boolean);
  if(v.length&&/^(tx_hash|txid|hash|transaction_hash)$/i.test(v[0]))v.shift();
  if(v.length<1||v.length>10)throw Error(LT("بین یک تا ده هش وارد کنید.","Enter between one and ten hashes."));
  return [...new Set(v.map(normalizeHash))];
}
function csvCell(value){let s=String(value??"");if(/^[=+\-@\t\r]/.test(s))s="'"+s;return '"'+s.replace(/"/g,'""')+'"';}
const coverageText=c=>c&&Array.isArray(c.requested)&&Array.isArray(c.published_ranges)?(LT("بازهٔ درخواستی: ","Requested range: ")+c.requested.join(LT(" تا "," to "))+LT(" | پوشش منتشرشده: "," | Published coverage: ")+(c.published_ranges.map(a=>a.join("–")).join(LT("، ",", "))||LT("هیچ","none"))+" | "+(c.complete_for_requested_range?LT("کامل برای همین بازه","Complete for this range"):LT("ناقص برای بازهٔ درخواست","Incomplete for requested range"))):LT("پوشش مشخص نشده است.","Coverage unknown.");
function flatten(results){
 const out=[];
 for(const r of results){
  if(r.error){out.push({type:"error",request:r.request,error:r.error,coverage:"unknown"});continue;}
  const d=r.data, cov=d.coverage||{};
  const common={request:r.request,asset:d.asset,source:d.source,covered:cov.complete_for_requested_range,published_ranges:JSON.stringify(cov.published_ranges||[]),truncated:d.truncated};
  if(Array.isArray(d.transfers))for(const x of d.transfers)out.push({type:"transfer",...common,position:x.position,tx_id:x.tx_id,event_path:x.event_path,from:x.from_id,to:x.to_id,amount_raw:x.amount_raw,decimals:x.decimals,amount:amount(x.amount_raw,x.decimals),block_hash:x.block_hash,block_time:x.block_time});
  if(Array.isArray(d.edges))for(const x of d.edges)out.push({type:"edge",...common,address:d.address,direction:x.direction,counterparty:x.counterparty_id,amount_raw:x.total_raw,decimals:6,amount:amount(x.total_raw,6),transfer_count:x.transfer_count});
 }
 return out;
}
function toCsv(rows){let cols=[...new Set(rows.flatMap(x=>Object.keys(x)))];return cols.length?cols.map(csvCell).join(",")+"\r\n"+rows.map(r=>cols.map(c=>csvCell(r[c])).join(",")).join("\r\n"):"";}
if(typeof module!=="undefined")module.exports={buildPath,amount,parseFile,csvCell,coverageText,flatten,toCsv};
if(typeof document!=="undefined"){
 const $=id=>document.getElementById(id),NS="http://www.w3.org/2000/svg";
 let results=[],visibleResults=[],pendingHashes=[],busy=false,ready=false,publicLists=[],customLists=[],chosen=new Set(),lastListSnapshot=null;
 const setStatus=(text,state="")=>{$("status").textContent=text;$("status").dataset.state=state;};
 function buttons(){$("run").disabled=busy||!ready||$("network").value!=="tron";$("batch").disabled=busy||!ready||$("network").value!=="tron"||!pendingHashes.length;$("json").disabled=busy||!results.length;$("csv").disabled=busy||!flatten(visibleResults).length;$("applyLists").disabled=busy||!results.length;}
 async function get(path,timeout=14000){
   const c=new AbortController(),t=setTimeout(()=>c.abort(),timeout);
   try{
    const r=await fetch(path,{method:"GET",cache:"no-store",credentials:"same-origin",signal:c.signal,headers:{"Accept":"application/json"}});
    const d=await r.json().catch(()=>({error:LT("پاسخ JSON در دسترس نیست","JSON response unavailable")}));
    if(!r.ok)throw Error("HTTP "+r.status+" · "+String(d.error||LT("خطا","Error")).slice(0,200)+(d.detail?" · "+String(d.detail).slice(0,300):""));
    return d;
   }finally{clearTimeout(t);}
 }
 async function loadCoverage(){
  try{const d=await get('/psi/api/v1/psi/coverage',12000);if(!Array.isArray(d.published_ranges)||!d.span||!Number.isFinite(d.coverage_percent)||d.span_positions<=0)throw Error(LT("پاسخ پوشش نامعتبر است","Invalid coverage response"));const nf=new Intl.NumberFormat(window.psiLang==='en'?'en-US':'fa-IR');$('coveragePct').textContent=nf.format(d.coverage_percent)+'٪';$('coverageBlocks').textContent=nf.format(d.published_positions);$('coverageGaps').textContent=nf.format(d.gap_positions);$('coverageStart').textContent=String(d.span[0]);$('coverageEnd').textContent=String(d.span[1]);$('coverageUpdated').textContent=LT("زمان خواندن رجیستر: ","Registry read at: ")+new Date(d.as_of).toLocaleString(window.psiLang==='en'?'en-US':'fa-IR',{timeZone:'Asia/Tehran'})+LT(" تهران | "," Tehran | ")+nf.format(d.published_ranges.length)+LT(" بازه"," ranges");$('coverageIntervals').textContent=d.published_ranges.map(r=>r.join(' – ')).join('  |  ');const svg=$('coverageBand');svg.replaceChildren();for(const [a,b] of d.published_ranges){const rect=el('rect',{x:800*(a-d.span[0])/d.span_positions,y:0,width:800*(b-a+1)/d.span_positions,height:26,fill:'#F2B705'});rect.append(el('title',{},`${a} – ${b}`));svg.append(rect);}$('coverageKpis').hidden=false;$('coverageChart').hidden=false;}catch(e){$('coverageUpdated').textContent=LT("پوشش در دسترس نیست؛ صفر فرض نمی‌شود. ","Coverage unavailable; not assumed zero. ")+e.message;}
 }
 async function health(){
  try{let h=await get("/psi/api/healthz",7000);ready=h.status==="ready"&&h.service==="omega-psi-readonly";$("health").textContent=ready?LT("API خواندنی در دسترس","Read-only API available"):LT("API آماده نیست","API not ready");}
  catch(e){ready=false;$("health").textContent=LT("API هنوز در دسترس نیست · ","API unavailable · ")+e.message;}
  buttons();
 }
 const listNames={ofac_sdn:"OFAC SDN",tether_blacklist:"Tether Blacklist"};
 function allLists(){return [...publicLists,...customLists];}
 function selectedLists(){return allLists().filter(l=>chosen.has(l.id));}
 function matches(address){return selectedLists().filter(l=>l.set.has(String(address)));}
 function tag(host,address){for(const l of matches(address)){const b=document.createElement("span");b.className="list-tag";b.textContent='#'+l.name.replace(/\s+/g,'_');host.append(' ',b);}}
 function drawLists(){const cards=$("listCards");cards.replaceChildren();for(const l of allLists()){const card=document.createElement('div');card.className='list-card';const label=document.createElement('label'),check=document.createElement('input');check.type='checkbox';check.checked=chosen.has(l.id);check.addEventListener('change',()=>{check.checked?chosen.add(l.id):chosen.delete(l.id);if(results.length)render();});const name=document.createElement('strong');name.textContent=l.name;label.append(check,name);card.append(label);let c=document.createElement('p');c.className='count';c.textContent=String(l.addresses.length);card.append(c);let info=document.createElement('p');info.textContent=l.private?LT("خصوصی · ذخیره در مرورگر","Private · browser storage"):`${LT("ترون · منبع عمومی · تاریخ آخرین ثبت: ","Tron · public source · last assertion: ")}${l.updated||LT("ناموجود","Unavailable")}${l.synced?LT(" · آخرین همگام‌سازی: "," · Last sync: ")+l.synced:''}`;card.append(info);let example=document.createElement('button');example.type='button';example.textContent=LT("نمونهٔ آدرس","Sample address");example.disabled=!l.addresses.length;example.addEventListener('click',()=>{$('network').value='tron';networkChange();$('kind').value='graph';kindChange();$('value').value=l.addresses[0];$('from').value='89154926';$('to').value='89154975';renderAlerts([{address:l.addresses[0],list:l.name}]);});card.append(example);if(l.private){let del=document.createElement('button');del.type='button';del.textContent=LT("حذف","Remove");del.onclick=()=>{customLists=customLists.filter(v=>v.id!==l.id);chosen.delete(l.id);saveCustom();drawLists();if(results.length)render();};card.append(del);}cards.append(card);}}
 function saveCustom(){try{localStorage.setItem('omega.psi.custom-lists.v1',JSON.stringify(customLists.map(({set,...v})=>v)));}catch(e){$('customStatus').textContent=LT("ذخیره محلی ناموفق؛ فهرست فقط در این نشست است.","Local save failed; list is available only in this session.");}}
 function restoreCustom(){try{const v=JSON.parse(localStorage.getItem('omega.psi.custom-lists.v1')||'[]');customLists=v.filter(x=>x.private&&Array.isArray(x.addresses)&&x.addresses.every(a=>ADDR.test(a))).slice(0,20).map(x=>({...x,set:new Set(x.addresses)}));}catch{customLists=[];}}
 async function loadLists(){restoreCustom();for(const l of customLists)chosen.add(l.id);try{const d=await get('/psi/public-lists.json',7000);lastListSnapshot=d.snapshot_at;publicLists=d.lists.filter(l=>l.chain_id===728126428&&listNames[l.source_key]&&Array.isArray(l.addresses)).map(l=>({id:l.source_key,name:listNames[l.source_key],addresses:l.addresses.filter(a=>ADDR.test(a)),set:new Set(l.addresses.filter(a=>ADDR.test(a))),updated:l.last_assertion_update?.slice(0,10),synced:l.last_synced_at?.slice(0,10),private:false}));for(const l of publicLists)chosen.add(l.id);drawLists();if(results.length)render();}catch(e){drawLists();const m=document.createElement('p');m.className='muted';m.textContent=LT("فهرست عمومی در دسترس نیست؛ نبود تطبیق فرض نمی‌شود.","Public list unavailable; no-match cannot be assumed.");$('listCards').prepend(m);}}
 $('customFile').addEventListener('change',async()=>{const f=$('customFile').files[0];if(f&&f.size<=1000000)$('customAddresses').value=await f.text();});
 $('addList').addEventListener('click',()=>{const name=$('customName').value.trim();const addresses=[...new Set($('customAddresses').value.split(/[\s,;]+/).map(x=>x.trim()).filter(x=>ADDR.test(x)))];if(!name||!addresses.length||addresses.length>5000||customLists.length>=20){$('customStatus').textContent=LT("نام و ۱ تا ۵۰۰۰ آدرس T معتبر وارد کنید (حداکثر ۲۰ لیست).","Enter a name and 1–5,000 valid T addresses (maximum 20 lists).");return;}const l={id:'custom:'+Date.now(),name,addresses,set:new Set(addresses),private:true};customLists.push(l);chosen.add(l.id);saveCustom();drawLists();$('customStatus').textContent=`${addresses.length}${LT(" آدرس در فهرست خصوصی مرورگر ثبت شد."," addresses saved in browser private list.")}`;$('customName').value='';$('customAddresses').value='';});
 function addressesOf(row){return [row.from_id,row.to_id,row.counterparty_id].filter(Boolean);}
 function applyListFilters(raw){const mode=$('listMode').value;if(mode==='tag'||!selectedLists().length)return raw;return raw.map(r=>{if(r.error)return r;const pred=o=>mode==='include'?addressesOf(o).some(a=>matches(a).length):!addressesOf(o).some(a=>matches(a).length);const d={...r.data};if(Array.isArray(d.transfers))d.transfers=d.transfers.filter(pred);if(Array.isArray(d.edges))d.edges=d.edges.filter(pred);return {...r,data:d};});}
 function renderAlerts(extra=[]){const box=$('listAlerts');box.replaceChildren();const hits=new Map();for(const row of extra)hits.set(row.address+'|'+row.list,row);for(const r of results){if(r.error)continue;const d=r.data;const a=[d.address,...(d.transfers||[]).flatMap(addressesOf),...(d.edges||[]).flatMap(addressesOf)].filter(Boolean);for(const address of a)for(const l of matches(address))hits.set(address+'|'+l.name,{address,list:l.name});}if($('kind').value==='graph'&&ADDR.test($('value').value))for(const l of matches($('value').value))hits.set($('value').value+'|'+l.name,{address:$('value').value,list:l.name});if(!hits.size){if(results.length){const p=document.createElement('div');p.className='list-alert info';p.textContent=publicLists.length?LT("در آدرس‌های همین پاسخ، تطبیق با فهرست‌های انتخاب‌شده پیدا نشد؛ این به معنی بی‌ریسک بودن یا بررسی کل تاریخچه نیست.","No selected-list match in the addresses of this response; not evidence of low risk or full history coverage."):LT("فهرست عمومی هنوز در دسترس نیست؛ تطبیق بررسی نشده.","Public list unavailable; matching not checked.");box.append(p);}return;}for(const h of hits.values()){const d=document.createElement('div');d.className='list-alert';d.textContent=LT("تطبیق ثبت‌شده با #","Recorded match with #")+h.list.replace(/\s+/g,'_')+' — ';const a=document.createElement('span');a.className='ltr';a.textContent=h.address;d.append(a);box.append(d);}}
 $('applyLists').addEventListener('click',()=>{if(results.length)render();});$('listMode').addEventListener('change',()=>{if(results.length)render();});
 function networkChange(){const n=$('network').value;$('networkMessage').textContent=n==='tron'?LT("دادهٔ TRON USDT متصل؛ فهرست‌های عمومی ثبت‌شده برای همین شبکه‌اند.","Tron USDT data connected; recorded public lists apply to this network."):n?LT("RPC در پای فهرست شده است، ولی انتشار ایندکس سای برای این شبکه هنوز تأیید نشده.","RPC listed in Pi; published Psi index is not verified for this network."):LT("شبکه را انتخاب کنید؛ ایندکس‌های موجود جدا از RPC هستند.","Choose a network; existing indexes are separate from RPC.");$('coverageDashboard').hidden=!!n&&n!=='tron';results=[];visibleResults=[];$('tables').replaceChildren();$('listAlerts').replaceChildren();$('graphWrap').hidden=true;$('kpis').hidden=true;$('coverage').textContent='';$('raw').textContent='—';setStatus(LT("نتیجه‌ای ثبت نشده است.","No result yet."));buttons();}
 $('network').addEventListener('change',networkChange);
 function table(title,rows,cols){
  let h=document.createElement("h3");h.textContent=title;$("tables").append(h);
  if(!rows.length){let p=document.createElement("p");p.textContent=LT("هیچ ردیفی در پاسخ این درخواست نیست. پوشش و محدودیت را بررسی کنید.","No rows returned; check coverage and limits.");$("tables").append(p);return;}
  const t=document.createElement("table"),thead=document.createElement("thead"),head=document.createElement("tr");
  for(const [label] of cols){let e=document.createElement("th");e.textContent=label;head.append(e);}thead.append(head);t.append(thead);
  const tb=document.createElement("tbody");
  for(const row of rows){let tr=document.createElement("tr");for(const [label,key,fn] of cols){let td=document.createElement("td");td.textContent=String(fn?fn(row):row[key]??"—");if(["tx_id","from_id","to_id","counterparty_id","event_path"].includes(key))td.className="hash";if(["from_id","to_id","counterparty_id"].includes(key))tag(td,row[key]);tr.append(td);}tb.append(tr);}
  t.append(tb);$("tables").append(t);
 }
 function el(tag,attrs={},text){let e=document.createElementNS(NS,tag);for(let [k,v] of Object.entries(attrs))e.setAttribute(k,String(v));if(text!==undefined)e.textContent=text;return e;}
 function showGraph(d){
  const svg=$("graph");svg.replaceChildren();$("graphWrap").hidden=false;$("nodeDetails").textContent="";
  const defs=el("defs"),marker=el("marker",{id:"tip",markerWidth:10,markerHeight:8,refX:8,refY:4,orient:"auto",markerUnits:"strokeWidth"});marker.append(el("path",{d:"M0,0 L8,4 L0,8z",fill:"#F2B705"}));defs.append(marker);svg.append(defs);
  const center={x:400,y:260},edges=d.edges.slice(0,20);
  if(!edges.length){svg.append(el("text",{x:400,y:260,"text-anchor":"middle",fill:"#d8d5c5"},LT("هیچ ارتباطی در پاسخ این استعلام نیست","No relationship returned")));return;}
  edges.forEach((r,i)=>{
   const theta=2*Math.PI*i/edges.length-Math.PI/2,x=center.x+300*Math.cos(theta),y=center.y+195*Math.sin(theta),dir=String(r.direction).toLowerCase();
   const inbound=["in","incoming","inbound","credit","received"].includes(dir),outbound=["out","outgoing","outbound","debit","sent"].includes(dir);
   const start=inbound?{x,y}:center,end=inbound?center:{x,y},dx=end.x-start.x,dy=end.y-start.y,dist=Math.hypot(dx,dy),off=26;
   const line=el("line",{x1:start.x+off*dx/dist,y1:start.y+off*dy/dist,x2:end.x-off*dx/dist,y2:end.y-off*dy/dist,stroke:"#F2B705","stroke-width":1.8,opacity:.75});
   if(inbound||outbound)line.setAttribute("marker-end","url(#tip)");
   svg.append(line);
   const labels=matches(r.counterparty_id);const g=el("g",{tabindex:0,role:"button","aria-label":String(r.counterparty_id),style:"cursor:pointer"});
   g.append(el("circle",{cx:x,cy:y,r:18,fill:"#202019",stroke:labels.length?"#ffb45c":"#F2B705","stroke-width":labels.length?4:2}));
   g.append(el("text",{x,y:y+31,"font-size":10,fill:"#fffdf0","text-anchor":"middle"},String(r.counterparty_id).slice(0,7)+"…"));
   if(labels.length)g.append(el("text",{x,y:y-25,"font-size":10,fill:"#ffb45c","text-anchor":"middle"},labels.map(l=>"#"+l.name.replace(/\s+/g,"_")).join(" ")));const reveal=()=>{$("nodeDetails").textContent=String(r.counterparty_id)+" | "+String(r.direction)+" | "+amount(r.total_raw,6)+" USDT | "+String(r.transfer_count)+" transfer(s) "+labels.map(l=>"#"+l.name.replace(/\s+/g,"_")).join(" ");};
   g.addEventListener("click",reveal);g.addEventListener("keydown",e=>{if(e.key==="Enter"||e.key===" "){e.preventDefault();reveal();}});
   svg.append(g);
  });
  svg.append(el("circle",{cx:400,cy:260,r:27,fill:"#F2B705"}),el("text",{x:400,y:265,"text-anchor":"middle",fill:"#181608","font-weight":"bold"},"T"),el("text",{x:400,y:302,"text-anchor":"middle",fill:"#fffdf0","font-size":11},String(d.address).slice(0,10)+"…"));
 }
 function render(){
  $("tables").replaceChildren();$("graphWrap").hidden=true;$("kpis").hidden=true;$("coverage").textContent="";$("raw").textContent=JSON.stringify(results,null,2);
  if(results.length===1&&!results[0].error){const d=results[0].data,rs=d.transfers||d.edges||[];const vals=rs.map(x=>BigInt(x.amount_raw??x.total_raw));const exact=rs.every(x=>x.decimals===undefined||Number(x.decimals)===6);$("kpiCount").textContent=String(rs.length);$("kpiTotal").textContent=exact?amount(vals.reduce((a,b)=>a+b,0n).toString(),6):"—";$("kpiCoverage").textContent=d.coverage?.complete_for_requested_range&&!d.truncated?LT("کامل در بازه","Complete in range"):LT("محدود","Limited");$("kpis").hidden=false;}
  visibleResults=applyListFilters(results);renderAlerts();
  for(const r of visibleResults){
   if(r.error){const p=document.createElement("p");p.textContent=r.request+" · "+r.error;p.className="status";p.dataset.state="error";$("tables").append(p);continue;}
   const d=r.data;const p=document.createElement("p");p.className="muted small";p.textContent=coverageText(d.coverage)+(d.truncated?LT(" | نتیجه محدود شده"," | Truncated result"):"");$("tables").append(p);
   if(Array.isArray(d.transfers))table(LT("انتقال‌ها · ","Transfers · ")+String(d.asset||""),d.transfers,[[LT("بلوک","Block"),"position"],[LT("تراکنش","Transaction"),"tx_id"],[LT("مبدأ","From"),"from_id"],[LT("مقصد","To"),"to_id"],[LT("مقدار USDT","Amount USDT"),"amount_raw",x=>amount(x.amount_raw,x.decimals)],[LT("مسیر رویداد","Event path"),"event_path"],[LT("زمان","Time"),"block_time"]]);
   if(Array.isArray(d.edges)){showGraph(d);table(LT("طرف‌های مقابل · ","Counterparties · ")+String(d.address),d.edges,[[LT("جهت","Direction"),"direction"],[LT("آدرس","Address"),"counterparty_id"],[LT("حجم USDT","USDT volume"),"total_raw",x=>amount(x.total_raw,6)],[LT("تعداد","Count"),"transfer_count"]]);}
  }
  if(results.length===1&&!results[0].error)$("coverage").textContent=coverageText(results[0].data.coverage);
  const ok=results.filter(x=>!x.error).length;const originalRows=flatten(results).length,shownRows=flatten(visibleResults).length;setStatus(ok+LT(" پاسخ موفق از "," successful responses of ")+results.length+LT(" استعلام. "," queries. ")+(shownRows!==originalRows?`${LT("فیلتر فهرست: ","List filter: ")}${shownRows}${LT(" از "," of ")}${originalRows}${LT(" ردیف. "," rows. ")}`:"")+(ok===results.length?"":LT("خطاها و پوشش ناتمام را در جدول ببینید.","See errors and incomplete coverage in the table.")),ok===results.length?"ok":"error");buttons();
 }
 async function requestOne(path){try{return {request:path,data:await get(path)};}catch(e){return {request:path,error:e.message};}}
 async function execute(paths){if(busy||!ready||$("network").value!=="tron")return;busy=true;results=[];$("kpis").hidden=true;$("tables").replaceChildren();$("graphWrap").hidden=true;$("coverage").textContent="";$("raw").textContent=LT("در حال دریافت","Loading");buttons();
  try{for(const p of paths){setStatus(LT("در حال استعلام ","Querying ")+(results.length+1)+LT(" از "," of ")+paths.length);results.push(await requestOne(p));}}
  finally{busy=false;render();}
 }
 function kindChange(){let k=$("kind").value;let label=$("valueLabel");label.firstChild.nodeValue=k==="block"?LT("ارتفاع بلوک","Block height"):k==="tx"?LT("هش تراکنش","Transaction hash"):LT("آدرس TRON","Tron address");$("value").placeholder=k==="block"?"89154947":k==="tx"?"64 hexadecimal characters":"T…";$("value").value="";$("range").hidden=k!=="graph";}
 $("kind").addEventListener("change",kindChange);
 $("sample").addEventListener("click",()=>{$("network").value="tron";networkChange();let k=$("kind").value;$("value").value=k==="block"?"89154947":k==="tx"?"3c2bd61d1468ccfb3352034663d4d6e5bdd6daaca83309dee27a383906590c6f":"TAnyF9ZPbGC7BXRcoqVpoTQCfHZGfNh8Hm";if(k==="graph"){$("from").value="89154926";$("to").value="89154975";}});
 $("query").addEventListener("submit",e=>{e.preventDefault();try{execute([buildPath($("kind").value,$("value").value,$("from").value,$("to").value,$("include").value,$("exclude").value)]);}catch(err){setStatus(err.message,"error");}});
 $("file").addEventListener("change",async()=>{pendingHashes=[];let f=$("file").files[0];try{if(!f||f.size>100000)throw Error(LT("فایل معتبر با حداکثر ۱۰۰ KB انتخاب کنید.","Choose a valid file up to 100 KB."));pendingHashes=parseFile(await f.text());$("fileStatus").textContent=pendingHashes.length+LT(" هش معتبر؛ آمادهٔ استعلام."," valid hashes; ready to query.");}catch(e){$("fileStatus").textContent=e.message;}buttons();});
 $("batch").addEventListener("click",()=>execute(pendingHashes.map(h=>BASE+"tx/"+h)));
 function download(data,type,ext){const blob=new Blob([data],{type}),url=URL.createObjectURL(blob),a=document.createElement("a");a.href=url;a.download="OmegaPsi-"+new Date().toISOString().slice(0,10)+"."+ext;a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);}
 $("json").addEventListener("click",()=>download(JSON.stringify({generated_at:new Date().toISOString(),risk:"not_validated",raw_results:results,filtered_results:visibleResults,list_mode:$("listMode").value,selected_lists:[...chosen]},null,2),"application/json","json"));
 $("csv").addEventListener("click",()=>download("\uFEFF"+toCsv(flatten(visibleResults)),"text/csv;charset=utf-8","csv"));
 function openExample(kind,value,from="",to=""){if(busy)return;$("network").value="tron";networkChange();$("kind").value=kind;kindChange();$("value").value=value;$("from").value=from;$("to").value=to;$("include").value="";$("exclude").value="";if(ready){try{execute([buildPath(kind,value,from,to,"","")]);}catch(e){setStatus(e.message,"error");}}}
 $("exampleBlock").onclick=()=>openExample("block","89154947");
 $("exampleTx").onclick=()=>openExample("tx","069c2f492699db1a76447eee185f1a4d49ce9466ca0957ffadcca6c8670b7824");
 $("exampleGraph").onclick=()=>openExample("graph","TSUUVjysXV8YqHytSNjfkNXnnB49QDvZpx","89154926","89154975");
 $("exampleAlert").onclick=()=>openExample("graph","TA3941uFAvmVibSkQ6fMJXxmaSNovX86mz","89154926","89154975");
 // Initial result is a clearly labelled historical example fetched from the live Ψ API, not a fixture.
 $("network").value="tron";networkChange();$("value").value="89154947";
 health().then(()=>{if(ready&&!busy&&$("kind").value==="block"&&$("value").value==="89154947"&&$("network").value==="tron")openExample("block","89154947");});loadCoverage();loadLists();
}

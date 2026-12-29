import json,re,sqlite3,datetime,time,collections,functools
from pathlib import Path
from decimal import Decimal
from starlette.routing import Route
from starlette.responses import JSONResponse
from starlette.concurrency import run_in_threadpool
from screening import conn,enqueue,selector,pi,ROOT
from attributions import normalized
P='/psi/api/v1/psi/bitcoin/screening'
HEX=re.compile(r'^[0-9a-f]{64}$')
def refdb():
 c=sqlite3.connect(f'file:{ROOT}/attributions.sqlite?mode=ro',uri=True);return c
def sources():
 with refdb() as c:return json.loads(c.execute('SELECT json FROM meta').fetchone()[0])
def lookup(addrs):
 out={}
 with refdb() as c:
  vals=list(set(addrs))
  for i in range(0,len(vals),500):
   xs=vals[i:i+500]
   for a,d in c.execute('SELECT address,evidence FROM records WHERE address IN ('+','.join('?' for _ in xs)+')',xs):out[a]=json.loads(d)
 return out
def rows_info(tx):
 addresses=[];scripts=missing=coinbase=0;ins=set();outs=collections.defaultdict(set)
 for side in ('inputs','outputs'):
  for x in tx.get(side,[]):
   if x.get('coinbase'):coinbase+=1;continue
   a=normalized(x.get('address'))
   if a:
    addresses.append((a,side,x.get('vin') if side=='inputs' else x.get('vout'),x.get('outpoint'),x.get('value_satoshi')))
    if side=='inputs':ins.add(a)
    elif x.get('value_satoshi') is not None:outs[x['value_satoshi']].add(a)
   elif x.get('address') is not None:missing+=1
   elif x.get('script_hash') and x.get('value_satoshi') is not None:scripts+=1
   else:missing+=1
 return addresses,scripts,missing,coinbase,ins,outs
def analyze(tx,known,info=None):
 a,s,m,c,ins,outs=info or rows_info(tx);tid=tx['txid'];alerts=[];direct=set()
 for addr,side,index,outpoint,value in a:
  if addr not in known:continue
  direct.add(addr)
  for e in known[addr]:
   alerts.append({**e,'kind':'exact_attribution','address':addr,'txid':tid,'side':side,'index':index,'outpoint':outpoint,'value_satoshi':value,'evidence':'Exact address match in dated source; attribution is the source assertion, not proof of present owner or wrongdoing.','explorer_url':f'https://rpcnode.ir/xi/#/btc/tx/{tid}','address_url':f'https://rpcnode.ir/xi/#/btc/address/{addr}'})
 if direct:
  alerts.append({'kind':'indirect_context','source_id':'omega_psi','type':'same_transaction','severity':'informational','confidence':'observed_co_participation','txid':tid,'matched_addresses':sorted(direct),'other_address_count':len(set(x[0] for x in a)-direct),'evidence':'Other participants appear in the same UTXO transaction; no identity, ownership, or illicit flow inference.','explorer_url':f'https://rpcnode.ir/xi/#/btc/tx/{tid}'})
 for v,oset in outs.items():
  if len(ins)>=5 and len(oset)>=5:
   alerts.append({'kind':'behavior_observation','source_id':'omega_psi','severity':'informational','confidence':'deterministic_observation','type':'equal_output_structure','txid':tid,'distinct_input_addresses':len(ins),'distinct_equal_output_addresses':len(oset),'equal_output_satoshi':v,'evidence':'At least five distinct input and five equal-value output addresses; compatible with collaborative transactions, not proof of CoinJoin or illicit activity.','explorer_url':f'https://rpcnode.ir/xi/#/btc/tx/{tid}'})
 if len(set.union(set(),*outs.values()))>=20:
  alerts.append({'kind':'behavior_observation','source_id':'omega_psi','severity':'informational','confidence':'deterministic_observation','type':'many_distinct_outputs','txid':tid,'distinct_output_addresses':len(set.union(set(),*outs.values())),'evidence':'Twenty or more distinct output addresses; possible batching, no risk inference.','explorer_url':f'https://rpcnode.ir/xi/#/btc/tx/{tid}'})
 return alerts
def job(block):
 b=selector(block) if len(str(block))!=24 else str(block)
 with conn() as c:
  r=c.execute('SELECT * FROM jobs WHERE hash=? OR selector=? OR id=? ORDER BY created DESC LIMIT 1',(b,b,b)).fetchone()
 return dict(r) if r else None
def intarg(q,k,default,maximum):
 v=int(q.get(k,default))
 if not 0<=v<=maximum:raise ValueError('Invalid '+k)
 return v
def filter_alerts(alerts,q):
 return [a for a in alerts if all(not q.get(k) or a.get(key)==q[k] for k,key in [('kind','kind'),('source','source_id'),('severity','severity'),('type','type')])]
def block_report(r,q,report_alerts=False):
 if not r:return {'ok':True,'status':'not_started','coverage':None,'alerts':[]}
 if r['status']=='duplicate':
  r=job(r['error'])
 m=json.loads(r['manifest']) if r['manifest'] else {}; expected=m.get('transaction_count')
 unique=set();direct=set();counts=collections.Counter();types=collections.Counter();ret=[]; n=0; limit=intarg(q,'limit',30,100);off=intarg(q,'offset',0,100000)
 with conn() as c:
  for row in c.execute('SELECT evidence FROM txs WHERE job=? ORDER BY position',(r['id'],)):
   tx=json.loads(row[0]);info=rows_info(tx);a,s,u,cb,_,_=info;addrs={x[0] for x in a};unique.update(addrs);counts.update({'transactions':1,'address_occurrences':len(a),'resolved_script_only':s,'unresolved':u,'coinbase_inputs':cb})
   k=lookup(addrs);direct.update(k);ats=analyze(tx,k,info);types.update(x['kind'] for x in ats)
   if report_alerts:
    for x in filter_alerts(ats,q):
     if off<=n<off+limit:ret.append(x)
     n+=1
 den=counts['address_occurrences']+counts['resolved_script_only']+counts['unresolved']
 return {'ok':True,'job_id':r['id'],'status':r['status'],'block_hash':r['hash'],'height':m.get('block_number'),'expected_transactions':expected,'transactions_checked':counts['transactions'],'transaction_coverage_pct':round(100*counts['transactions']/expected,5) if expected else None,'merkle_verified':bool(m),'unique_addresses_checked':len(unique),'address_occurrences_checked':counts['address_occurrences'],'resolved_script_only':counts['resolved_script_only'],'unresolved_input_output_items':counts['unresolved'],'coinbase_inputs':counts['coinbase_inputs'],'resolved_item_coverage_pct':round(100*(den-counts['unresolved'])/den,5) if den else None,'exact_matched_unique_addresses':len(direct),'alert_counts_by_kind':dict(types),'coverage_scope':'Only retrieved transactions; script-only outputs counted as resolved but not conventional addresses. Lists are snapshots, not universal threat coverage.','sources':sources(),'created_at':r['created'],'updated_at':r['updated'],'error':r['error'],'retry_count':r['retries'],'alerts':ret,'filtered_alert_count':n if report_alerts else None,'next_offset':off+len(ret) if report_alerts and n>off+len(ret) else None}
def transaction_report(h,q):
 if not HEX.fullmatch(h):raise ValueError('Invalid txid')
 tx=None;source_set=set();complete=False;err=None
 with conn() as c:
  row=c.execute('SELECT evidence FROM txs WHERE txid=? LIMIT 1',(h,)).fetchone()
 if row:tx=json.loads(row[0]);complete=True;source_set.add(tx.get('raw_source','OmegaPi'))
 else:
  tx={'txid':h,'inputs':[],'outputs':[]};offset=0
  for _ in range(10):
   try:
    p=pi('getTransaction',{'tx_hash':h,'offset':offset,'limit':100},False);source_set.add(p.get('source','OmegaPi'));tx['inputs']+=p['inputs'];tx['outputs']+=p['outputs'];tx['status']=p['status'];tx['input_count']=p['input_count'];tx['output_count']=p['output_count'];offset=p['next_offset']
    if offset is None:complete=True;break
   except Exception as e:err=str(e)[:250];break
 info=rows_info(tx);a,s,u,cb,_,_=info;known=lookup(x[0] for x in a);alerts=filter_alerts(analyze(tx,known,info),q);lim=intarg(q,'limit',30,100);off=intarg(q,'offset',0,100000)
 return {'ok':bool(complete or tx['inputs'] or tx['outputs']),'txid':h,'complete_for_transaction':complete,'inputs_retrieved':len(tx['inputs']),'outputs_retrieved':len(tx['outputs']),'input_count':tx.get('input_count',len(tx['inputs'])),'output_count':tx.get('output_count',len(tx['outputs'])),'unique_addresses_checked':len(set(x[0] for x in a)),'unresolved_items':u,'script_only':s,'exact_matched_unique_addresses':len(known),'alerts':alerts[off:off+lim],'filtered_alert_count':len(alerts),'next_offset':off+lim if off+lim<len(alerts) else None,'raw_sources':list(source_set),'error':err,'interpretation':'Exact address list matches and transaction structure only; not ownership or criminality.'}
def address_report(a,q):
 a=normalized(a)
 if not a:raise ValueError('Invalid BTC address')
 ats=[{**x,'kind':'exact_attribution','address':a,'explorer_url':f'https://rpcnode.ir/xi/#/btc/address/{a}'} for x in lookup([a]).get(a,[])]
 ats=filter_alerts(ats,q)
 return {'ok':True,'address':a,'alerts':ats,'exact_match_count':len(ats),'sources':sources(),'scope':'Exact address match only. No inference from unrelated addresses and no assurance a non-match is safe.'}
def supply(h):
 left=h+1;s=0
 for era in range(64):
  n=min(left,210000);s+=n*(5000000000>>era);left-=n
  if left<=0:break
 return s
def btc(v):return str(Decimal(v).scaleb(-8)) if v is not None else None
def stats():
 head=pi('getNetworkStatus',{},False);h=head.get('block_number',head.get('latest_block'));h=int(h) if h is not None else None
 try:ext=pi('getNetworkStatistics',{},True)
 except Exception as e:ext={'error':str(e),'data':None}
 d=ext.get('data') or {};v=d.get('circulation')
 return {'ok':True,'head':head,'height':h,'theoretical_subsidy_btc':btc(supply(h)) if h is not None else None,'theoretical_maximum_btc':btc(supply(210000*64-1)), 'reported_circulation_btc':btc(v),'positive_balance_addresses':d.get('hodling_addresses'),'utxo_count':None,'utxo_total_btc':None,'provider_data':ext,'limitations':'Provider reported circulation is distinct from protocol issuance and UTXO set value. UTXO set count/value unavailable without authorized node/index; aggregate endpoint declined access. Positive-balance addresses are not distinct owners.'}
def endpoint(action):
 async def f(req):
  q=dict(req.query_params)
  try:
   if action=='block':
    b=q.get('block','latest')
    if req.method=='POST':
     j=await run_in_threadpool(enqueue,b)
     return JSONResponse(await run_in_threadpool(block_report,job(j),q,False))
    r=job(b);return JSONResponse(await run_in_threadpool(block_report,r,q,False))
   if action=='alerts':return JSONResponse(await run_in_threadpool(block_report,job(q.get('block','latest')),q,True))
   if action=='transaction':return JSONResponse(await run_in_threadpool(transaction_report,q.get('txid','').lower(),q))
   if action=='address':return JSONResponse(await run_in_threadpool(address_report,q.get('address',''),q))
   if action=='stats':return JSONResponse(await run_in_threadpool(stats))
   if action=='sources':return JSONResponse(await run_in_threadpool(sources))
  except ValueError as e:return JSONResponse({'ok':False,'error':str(e)},400)
  except Exception as e:return JSONResponse({'ok':False,'error':str(e)[:220]},503)
 return f
routes=[Route(P+'/'+p,endpoint(p),methods=['GET','POST'] if p=='block' else ['GET']) for p in ['block','alerts','transaction','address','stats','sources']]

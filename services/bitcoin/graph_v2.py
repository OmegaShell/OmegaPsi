"""Transaction graph expansion for Bitcoin. Edges model UTXOs, never inferred ownership/payment pairs."""
import re, time
from starlette.responses import JSONResponse
from starlette.routing import Route
H=re.compile(r'^[a-fA-F0-9]{64}$')
A=re.compile(r'^(?:[13][1-9A-HJ-NP-Za-km-z]{25,34}|bc1[ac-hj-np-z02-9]{11,87})$')
OUT=re.compile(r'^([a-fA-F0-9]{64}):([0-9]{1,6})$')
def canonical(id):
 k,sep,v=id.partition(':')
 if k in ('tx','script') and H.fullmatch(v):return k,v.lower()
 if k=='utxo' and OUT.fullmatch(v):
  h,i=v.rsplit(':',1)
  if int(i)<=100000:return k,h.lower()+':'+str(int(i))
 if k=='address' and A.fullmatch(v):return k,v
 raise ValueError('Unsupported graph node identifier')
class Model:
 def __init__(self,attributions):
  self.n={};self.e={};self.attrs=attributions
 def node(self,id,kind,**meta):
  old=self.n.get(id,{})
  new={**old,'id':id,'type':kind,**{k:v for k,v in meta.items() if v is not None}}
  self.n[id]=new;return id
 def edge(self,src,dst,kind,ref,value=None):
  id=kind+'|'+src+'|'+dst+'|'+ref
  self.e[id]={'id':id,'source':src,'target':dst,'kind':kind,'outpoint':ref,'amount_satoshi':value}
 def tx(self,h,status=None,**meta):
  if not H.fullmatch(h):raise ValueError('Invalid txid')
  return self.node('tx:'+h,'transaction',txid=h,block_height=(status or {}).get('block_height'),timestamp=(status or {}).get('block_time'),confirmed=(status or {}).get('confirmed'),expandable=True,**meta)
 def utxo(self,rec,spent=None):
  ref=rec.get('outpoint')
  if not ref or not OUT.fullmatch(ref):raise ValueError('Missing exact UTXO outpoint')
  u=self.node('utxo:'+ref,'utxo',outpoint=ref,txid=rec['txid'],vout=rec['vout'],amount_satoshi=rec.get('value_satoshi'),script_hash=rec.get('script_hash'),script_type=rec.get('script_type'),address=rec.get('address'),spent=spent,expandable=True)
  addr=rec.get('address');sc=rec.get('script_hash')
  if addr and A.fullmatch(addr):
   a=self.node('address:'+addr,'address',address=addr,alerts=['OFAC_SDN'] if addr in self.attrs else [],expandable=True)
   self.edge(u,a,'locking_condition',ref)
  elif sc and H.fullmatch(sc):
   a=self.node('script:'+sc,'script',script_hash=sc,script_type=rec.get('script_type'),script_hex=rec.get('script_hex'),expandable=True)
   self.edge(u,a,'locking_condition',ref)
  return u
 def input(self,tx,r):
  if r.get('coinbase'):
   c=self.node('coinbase:'+tx[3:],'coinbase',expandable=False);self.edge(c,tx,'coinbase','coinbase');return
  u=self.utxo(r,True);p=self.tx(r['txid'])
  self.edge(p,u,'created',r['outpoint'],r.get('value_satoshi'))
  self.edge(u,tx,'spent',r['outpoint'],r.get('value_satoshi'))
 def output(self,tx,r,spend=None):
  u=self.utxo(r,spend.get('spent') if spend else None)
  self.edge(tx,u,'created',r['outpoint'],r.get('value_satoshi'))
  if spend and spend.get('spent'):
   n=self.tx(spend['spending_txid'],spend.get('status'),spending_vin=spend.get('spending_vin'))
   self.edge(u,n,'spent',r['outpoint'],r.get('value_satoshi'))
 def response(self,root,**meta):
  from screen_api import lookup
  attrs=lookup([n['address'] for n in self.n.values() if n.get('address')])
  for n in self.n.values():
   if n.get('address') in attrs:
    n['alerts']=sorted({x['source_id'] for x in attrs[n['address']]})
    n['attribution_evidence']=attrs[n['address']]
  meta['attribution_scope']='Exact dated list assertions for loaded addresses only; not indirect risk scoring'
  return {'ok':True,'network':'bitcoin','root_id':root,'nodes':list(self.n.values()),'edges':list(self.e.values()),'scope':'verified UTXO and locking-condition relationships; not inferred person-to-person ownership','source':'OmegaPsi ← OmegaPi native Bitcoin RPC','historical_index':False,**meta}
def install(native,lists):
 async def step(node,direction='both',limit=8,offset=0,cursor=None):
  k,v=canonical(node)
  if direction not in ('in','out','both') or not 1<=limit<=10 or not 0<=offset<=100000:raise ValueError('Invalid expansion direction, limit or offset')
  if cursor and not H.fullmatch(cursor):raise ValueError('Invalid history cursor')
  source,known=lists();m=Model(known);meta={'direction':direction,'offset':offset,'next_offset':None,'next_cursor':None,'list_source':{'name':'OFAC SDN','source_published_at':source['source_published_at'],'count':source['distinct_addresses']}}
  if k=='tx':
   t=await native('getTransaction',{'tx_hash':v,'offset':offset,'limit':limit})
   root=m.tx(v,t['status'],fee_satoshi=t['fee_satoshi'],input_count=t['input_count'],output_count=t['output_count'])
   spends={}
   if direction in ('out','both'):
    s=await native('getOutputSpends',{'tx_hash':v,'offset':offset,'limit':limit})
    spends={x['outpoint']:x for x in s['outputs']}
    for r in t['outputs']:m.output(root,r,spends.get(r['outpoint']))
   if direction in ('in','both'):
    for r in t['inputs']:m.input(root,r)
   meta.update(next_offset=t['next_offset'],transaction=t['transaction_hash'],complete_for_selected_page=True)
  elif k=='utxo':
   h,i=v.rsplit(':',1);i=int(i)
   t=await native('getTransaction',{'tx_hash':h,'offset':i,'limit':1})
   r=next((x for x in t['outputs'] if x['vout']==i),None)
   if not r:raise ValueError('Outpoint does not exist')
   spend=None
   if direction in ('out','both'):
    spend=await native('getOutputSpend',{'tx_hash':h,'vout':i})
    if spend['outpoint']!=v:raise ValueError('Outpoint identity mismatch')
   root=m.utxo(r,spend.get('spent') if spend else None)
   if direction in ('in','both'):m.edge(m.tx(h,t['status']),root,'created',v,r['value_satoshi'])
   if spend and spend['spent']:
    # Cross-check the consuming input against the exact txid:vout; no assumed address relation.
    consumer=await native('getTransaction',{'tx_hash':spend['spending_txid'],'offset':spend['spending_vin'],'limit':1})
    inp=next((x for x in consumer['inputs'] if x.get('vin')==spend['spending_vin']),None)
    if not inp or inp.get('outpoint')!=v or inp.get('value_satoshi')!=r['value_satoshi']:raise ValueError('Consumer input does not match output')
    n=m.tx(consumer['transaction_hash'],consumer['status'],fee_satoshi=consumer['fee_satoshi'])
    m.edge(root,n,'spent',v,r['value_satoshi']);meta['consumer_input_verified']=True
   if spend:meta['spent']=spend['spent']
  else:
   root=m.node(k+':'+v,k,address=v if k=='address' else None,script_hash=v if k=='script' else None,alerts=['OFAC_SDN'] if k=='address' and v in known else [],expandable=True)
   hist=await native('getGraphHistory',{'node_type':k,'node_value':v,'after_txid':cursor})
   items=hist['transactions'][:limit]
   for t in items:
    n=m.tx(t['txid'],t['status'])
    if direction in ('in','both'):
     for r in t['outputs']:m.output(n,r)
    if direction in ('out','both'):
     for r in t['inputs']:m.input(n,r)
   meta.update(next_cursor=items[-1]['txid'] if len(hist['transactions'])>limit else hist['next_after_txid'],page_count=len(items),provider_rows=hist['provider_rows'],history_scope='one source page only',truncated=any(t['truncated'] for t in items))
  return m.response(root,**meta)
 async def seed(req):
  try:
   h=req.path_params['hash']
   # Seed does not fetch every spender: only expand requested branch later.
   if not H.fullmatch(h):raise ValueError('Invalid transaction hash')
   t=await native('getTransaction',{'tx_hash':h,'offset':0,'limit':10})
   source,known=lists();m=Model(known);root=m.tx(h,t['status'],fee_satoshi=t['fee_satoshi'],input_count=t['input_count'],output_count=t['output_count'])
   for r in t['inputs']:m.input(root,r)
   for r in t['outputs']:m.output(root,r)
   return JSONResponse(m.response(root,next_offset=t['next_offset'],initial=True,list_source={'name':'OFAC SDN','source_published_at':source['source_published_at'],'count':source['distinct_addresses']}))
  except ValueError as e:return JSONResponse({'ok':False,'error':str(e)[:160]},400)
  except Exception as e:return JSONResponse({'ok':False,'error':str(e)[:160]},503)
 async def expand(req):
  try:
   q=req.query_params;r=await step(q.get('node',''),q.get('direction','both'),int(q.get('limit','8')),int(q.get('offset','0')),q.get('cursor') or None)
   return JSONResponse(r)
  except ValueError as e:return JSONResponse({'ok':False,'error':str(e)[:160]},400)
  except Exception as e:return JSONResponse({'ok':False,'error':str(e)[:160]},503)
 return [Route('/psi/api/v1/psi/bitcoin/graph/{hash}',seed),Route('/psi/api/v1/psi/bitcoin/expand',expand)],step


"""OmegaPsi Bitcoin attribution and transaction-local UTXO graph. No historical index claim."""
import json,re,datetime,asyncio,collections,time
from pathlib import Path
from decimal import Decimal
import httpx
from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Route
D=Path(__file__).resolve().parent
PI='http://127.0.0.1:18678/main/native/bitcoin'
HASH=re.compile(r'^[a-fA-F0-9]{64}$')
ADDR=re.compile(r'^(?:[13][1-9A-HJ-NP-Za-km-z]{25,34}|bc1[ac-hj-np-z02-9]{11,87})$')
LIST=D/'bitcoin-ofac.json'
def lists():
 d=json.loads(LIST.read_text());return d,set(d['addresses'])
def matches(addresses):
 d,known=lists();a={x for x in addresses if isinstance(x,str) and ADDR.fullmatch(x)}
 return {'matched_addresses':[{'address':v,'list':'OFAC_SDN','source_published_at':d['source_published_at']} for v in sorted(a&known)],'count_checked':len(a),'source':{k:v for k,v in d.items() if k!='addresses'},'interpretation':'Exact membership in official dated list; no risk score or proof of absence of risk.'}
cache={};lock=asyncio.Lock()
async def native(method,params):
 key=json.dumps([method,params],sort_keys=True)
 if key in cache and time.monotonic()-cache[key][0]<120:return cache[key][1]
 async with lock:
  if key in cache and time.monotonic()-cache[key][0]<120:return cache[key][1]
  async with httpx.AsyncClient(timeout=20,trust_env=False) as c:
   r=await c.post(PI,json={'jsonrpc':'2.0','id':1,'method':method,'params':params});r.raise_for_status();d=r.json()
   if d.get('error'):raise ValueError(d['error']['message'])
   result=d['result'];assert result['network']=='bitcoin'
   if len(cache)>=128:cache.pop(next(iter(cache)))
   cache[key]=(time.monotonic(),result)
   return result
def graph(tx):
 node='tx:'+tx['transaction_hash'];edges=[]
 for i,x in enumerate(tx['inputs'],tx['offset']):
  a=x['address'] or ('coinbase' if x['coinbase'] else 'input:'+str(i))
  edges.append({'from_id':a,'to_id':node,'amount_raw':x['value_satoshi'],'decimals':8,'kind':'utxo_input','index':i})
 for i,x in enumerate(tx['outputs'],tx['offset']):
  a=x['address'] or 'script-output:'+str(i)
  edges.append({'from_id':node,'to_id':a,'amount_raw':x['value_satoshi'],'decimals':8,'kind':'utxo_output','index':i})
 return edges
async def health(req):return JSONResponse({'status':'ready','service':'OmegaPsi Bitcoin','coverage':'transaction-local from OmegaPi; no historical index','attribution_count':len(lists()[1])})
async def address(req):
 a=req.path_params['address']
 if not ADDR.fullmatch(a):return JSONResponse({'error':'Invalid Bitcoin address'},400)
 return JSONResponse({'ok':True,'network':'bitcoin','address':a,**matches([a])})
async def transaction(req):
 h=req.path_params['hash'];offset=req.query_params.get('offset','0')
 if not HASH.fullmatch(h) or not offset.isdecimal() or int(offset)>100000:return JSONResponse({'error':'Invalid hash or offset'},400)
 try:
  tx=await native('getTransaction',{'tx_hash':h,'offset':int(offset),'limit':100})
  edges=graph(tx);addresses=[a for x in tx['inputs']+tx['outputs'] if (a:=x.get('address'))]
  return JSONResponse({'ok':True,'network':'bitcoin','asset':'BTC','source':'OmegaPsi from OmegaPi UTXO transaction','scope':'transaction-local UTXO input/output graph (not inferred direct person-to-person flow)','coverage':{'historical_index':False,'complete_for_transaction':tx['offset']==0 and tx['next_offset'] is None},'truncated':tx['next_offset'] is not None,'transaction':tx,'edges':edges,**matches(addresses)})
 except Exception as e:return JSONResponse({'ok':False,'error':str(e)[:160]},503)
from graph_v2 import install
graph_routes,expand_graph=install(native,lists)
import sys
sys.path.insert(0,'/home/omega/deploy/omega-bitcoin-screening')
from screen_api import routes as screening_routes
app=Starlette(routes=[Route('/psi/api/v1/psi/bitcoin/healthz',health),Route('/psi/api/v1/psi/bitcoin/address/{address}',address),Route('/psi/api/v1/psi/bitcoin/tx/{hash}',transaction)]+graph_routes+screening_routes)
if __name__=='__main__':
 import uvicorn
 uvicorn.run(app,host='127.0.0.1',port=18680,access_log=False)


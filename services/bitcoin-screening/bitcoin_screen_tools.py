import httpx
from fastmcp.exceptions import ToolError
BASE='http://127.0.0.1:18680/psi/api/v1/psi/bitcoin/screening/'
async def call(path,params=None,method='GET'):
 try:
  async with httpx.AsyncClient(timeout=35,trust_env=False) as c:
   r=await c.request(method,BASE+path,params=params);d=r.json()
   if r.status_code!=200:return {'ok':False,'http_status':r.status_code,**d}
   return d
 except Exception:return {'ok':False,'error':'OmegaPsi screening endpoint unavailable'}
def register(mcp,brand,A):
 @mcp.tool(annotations={**A,'openWorldHint':True},**brand('psi','Screen Bitcoin block'))
 async def check_psi_bitcoin_block_attributions(block:str='latest',start:bool=True)->dict:
  """Start/resume one bounded server-side UTXO screening job by height, hash or latest; or poll with start=false. Status/actual coverage, not synchronous full block. Exact list membership and non-accusatory structural observations. No implied safety for nonmatches."""
  return await call('block',{'block':block},'POST' if start else 'GET')
 @mcp.tool(annotations=A,**brand('psi','Bitcoin block alerts'))
 async def get_psi_bitcoin_block_alerts(block:str='latest',limit:int=30,offset:int=0,kind:str='',source:str='',severity:str='',type:str='')->dict:
  """Read saved block screening results with coverage and pagination. Does not start a job. Filter kind exact_attribution, indirect_context, behavior_observation; severity listed, documented, informational."""
  return await call('alerts',{'block':block,'limit':limit,'offset':offset,'kind':kind,'source':source,'severity':severity,'type':type})
 @mcp.tool(annotations={**A,'openWorldHint':True},**brand('psi','Bitcoin transaction alerts'))
 async def get_psi_bitcoin_transaction_alerts(txid:str,limit:int=30,offset:int=0,kind:str='',source:str='',severity:str='',type:str='')->dict:
  """Check inputs/outputs against dated lists, with evidence and structural observations; reports incomplete coverage if provider or page budget limited. Not an accusation."""
  return await call('transaction',{'txid':txid,'limit':limit,'offset':offset,'kind':kind,'source':source,'severity':severity,'type':type})
 @mcp.tool(annotations=A,**brand('psi','Bitcoin address alerts'))
 async def get_psi_bitcoin_address_alerts(address:str,kind:str='',source:str='',severity:str='',type:str='')->dict:
  """Exact address list assertions with provenance and dates. No match does not mean safe, no ownership inference."""
  return await call('address',{'address':address,'kind':kind,'source':source,'severity':severity,'type':type})
 @mcp.tool(annotations={**A,'openWorldHint':True},**brand('psi','Bitcoin network statistics'))
 async def get_bitcoin_network_statistics()->dict:
  """Live Pi head and theoretical subsidy schedule; dated provider-reported circulation and positive-balance addresses, distinct from UTXO set. Explicit null when exact UTXO set stats unavailable."""
  return await call('stats')
